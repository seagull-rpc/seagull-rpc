package rpc

import (
	"context"
	"errors"
	"fmt"
	"net/rpc"

	"github.com/v-grabko1999/seagull-rpc/internal/broadcast"
	"github.com/v-grabko1999/seagull-rpc/internal/drivercontrol"
	"github.com/v-grabko1999/seagull-rpc/internal/observe"
)

// NewEndpoint constructs an Endpoint over codec.
//
// The endpoint handles requests and responses in both directions. Call
// [Endpoint.Serve] to process messages until disconnection or error.
//
// A nil registry accepts no application methods.
func NewEndpoint(codec Codec, registry *Registry) *Endpoint {
	return NewEndpointWithContext(context.Background(), codec, registry, nil)
}

// NewEndpointWithPerm constructs an endpoint with the given access policy.
//
// A nil policy adds no connection restrictions. A nil registry accepts no
// application methods.
func NewEndpointWithPerm(codec Codec, registry *Registry, perm *Permission) *Endpoint {
	return NewEndpointWithContext(context.Background(), codec, registry, perm)
}

// NewEndpointWithContext keeps the authenticated session's context values
// available on streams as well as unary calls. A channel never supplies them.
// Canceling ctx stops Serve and closes the codec.
func NewEndpointWithContext(ctx context.Context, codec Codec, registry *Registry, perm *Permission) *Endpoint {
	if registry == nil {
		registry = dummyRegistry
	}
	e := newEndpoint(ctx, codec, registry)
	e.perm = perm
	return e
}

func newEndpoint(ctx context.Context, codec Codec, registry *Registry) *Endpoint {
	if observe.From(ctx) == nil {
		ctx = observe.Side(ctx, "")
	}
	e := &Endpoint{
		codec:           codec,
		done:            make(chan struct{}),
		terminal:        make(chan error, 1),
		inbound:         make(chan *Message),
		controlHandlers: make(map[string]func(*Message)),
	}
	e.lifetime, e.cancel = context.WithCancel(ctx)
	e.scope = observe.From(ctx)
	e.session.peer = e
	e.server.registry = registry
	e.client.pending = make(map[uint64]pendingCall)
	e.client.abandoned = make(map[uint64]bool)
	return e
}

// Allows checks the current policy for this session, including separate file streams.
func (e *Endpoint) Allows(method string) bool {
	return !e.session.identity.retired.Load() && e.perm.Allows(method) && (e.server.registry == nil || e.server.registry.roles.Load().allows(method, &e.session))
}

func (e *Endpoint) serveRequest(msg *Message) error {
	e.capture(msg)
	e.receive(msg)
	if msg.Func == BatchFunction {
		return e.launch(msg, nil)
	}
	if !e.Allows(msg.Func) {
		return e.rejectRequest(msg, phasePermission, "forbidden: function is not permitted")
	}
	e.server.registry.mu.RLock()
	fn := e.server.registry.functions[msg.Func]
	e.server.registry.mu.RUnlock()
	if fn == nil {
		return e.rejectRequest(msg, phaseLookup, "No such function.")
	}
	return e.launch(msg, fn)
}

func (e *Endpoint) rejectRequest(msg *Message, phase callPhase, reason string) error {
	if e.scope != nil {
		defer e.traceRejection(msg, phase)()
	}
	ctx := msg.Context
	msg.Error = &Error{Msg: reason}
	reportFailure(ctx, phase, msg.Error)
	msg.Func, msg.Args, msg.Result = "", nil, nil
	if err := e.send(msg); err != nil {
		reportFailure(ctx, phaseSend, &Error{})
		if e.fatalWriteError(err) {
			return err
		}
	}
	return nil
}

func (e *Endpoint) serveResponse(msg *Message) error {
	e.client.mutex.Lock()
	p, found := e.client.pending[msg.ID]
	lateReset, abandoned := e.client.abandoned[msg.ID]
	if msg.Reset && (e.onReset == nil || !(found && permitsReset(p.call.ServiceMethod) || lateReset)) {
		// Leave the call registered so that shutdown completes its caller.
		e.client.mutex.Unlock()
		return errUnexpectedReset
	}
	delete(e.client.pending, msg.ID)
	delete(e.client.abandoned, msg.ID)
	e.client.mutex.Unlock()

	if !found {
		if abandoned {
			if msg.Reset {
				return e.restart(context.Background())
			}
			return nil
		}
		return fmt.Errorf("Server responded with unknown seq %v", msg.ID)
	}

	call, flight := p.call, p.flight
	flight.Received(msg.Timing)
	if msg.Error == nil {
		if call.Reply != nil {
			started := msg.Timing.Start()
			err := e.codec.UnmarshalResult(msg, call.Reply)
			msg.Timing.End("result", started, 0, 0)
			if err != nil {
				call.Error = e.localFailure(p, phaseResult, fmt.Errorf("rpc: unmarshal result: %w", err))
			}
		}
	} else {
		e.outgoingFailure(p, phaseResponse, msg.Error)
		call.Error = msg.Error.remote()
	}

	flight.Finish(call.Error)
	if msg.Reset {
		if err := e.restart(p.ctx); err != nil {
			call.Error = errors.Join(call.Error, err)
		}
	}
	completeCall(call, call.Error)
	return nil
}

// Serve reads messages from the codec and dispatches requests and responses.
//
// Serve closes the codec and waits for active handlers before returning.
// Once Serve starts, another call on the same endpoint returns
// [ErrEndpointAlreadyServing].
func (e *Endpoint) Serve() (serveErr error) {
	e.lifecycleMu.Lock()
	if e.serving {
		e.lifecycleMu.Unlock()
		return ErrEndpointAlreadyServing
	}
	if e.closed {
		err := e.closeReason
		e.lifecycleMu.Unlock()
		if err != nil {
			return err
		}
		return ErrEndpointClosed
	}
	e.serving = true
	e.lifecycleMu.Unlock()

	e.startReader(e.codec)

	defer func() {
		e.shutdown(serveErr)
		e.readers.Wait()
		e.server.running.Wait()
	}()

	done := e.lifetime.Done()
	for {
		select {
		case <-done:
			e.lifecycleMu.Lock()
			serveErr = e.closeReason
			e.lifecycleMu.Unlock()
			if serveErr == nil {
				serveErr = context.Cause(e.lifetime)
			}
			return serveErr
		case err := <-e.terminal:
			serveErr = err
			return serveErr
		case msg := <-e.inbound:
			if msg.Func != "" {
				if msg.Reset {
					return errUnexpectedReset
				}
				if e.session.identity.retired.Load() {
					continue
				}
			}
			if msg.Func == CancelFunction && msg.ID == 0 {
				e.cancelInbound(msg)
				continue
			}
			if isControlFunction(msg.Func) {
				e.controlMu.RLock()
				handler := e.controlHandlers[msg.Func]
				e.controlMu.RUnlock()
				if handler != nil {
					handler(msg)
				} else if msg.ID != 0 {
					if err := e.sendControlError(msg.ID, msg.ChannelID, "unsupported internal control function"); err != nil && e.fatalWriteError(err) {
						serveErr = err
						return serveErr
					}
				}
				continue
			}

			if msg.Func != "" {
				serveErr = e.serveRequest(msg)
			} else {
				serveErr = e.serveResponse(msg)
			}
			if serveErr != nil {
				return serveErr
			}
		}
	}
}

// Close shuts down the transport and releases pending calls. It is safe to
// call concurrently. A call on an endpoint that is already closed returns nil.
func (e *Endpoint) Close() error {
	closedNow, err := e.shutdown(ErrEndpointClosed)
	if !closedNow {
		return nil
	}
	return err
}

// send writes a message through the codec. Serve and outgoing calls may run
// concurrently, so WriteMessage must support concurrent use.
func (e *Endpoint) send(msg *Message) error {
	if msg.Func == "" {
		if msg.Timing != nil {
			msg.Timing.Flow = observe.Reply
		}
		msg.TraceParent, msg.TraceState = "", ""
		msg.BudgetUS, msg.StreamID, msg.Context = 0, 0, nil
	}
	if msg.replySink != nil {
		return msg.replySink(msg)
	}
	// An untagged request or notification expects no correlated reply. All completion
	// paths pass through here, including permission errors.
	if msg.ID == 0 && msg.Func == "" {
		if msg.ReleaseNotification != nil {
			msg.ReleaseNotification()
		}
		return nil
	}
	if err := e.codec.WriteMessage(msg); err != nil {
		if e.fatalWriteError(err) {
			e.shutdown(fmt.Errorf("seagull primary transport write: %w", err))
		}
		return err
	}
	return nil
}

func (e *Endpoint) fatalWriteError(err error) bool {
	policy, aware := e.codec.(interface{ FatalWriteError(error) bool })
	return !aware || policy.FatalWriteError(err)
}

func (e *Endpoint) startReader(transport MessageTransport) {
	e.readers.Add(1)
	go func() {
		defer e.readers.Done()
		for {
			var msg Message
			if err := transport.ReadMessage(&msg); err != nil {
				select {
				case <-e.done:
					return
				default:
				}
				select {
				case e.terminal <- err:
				default:
				}
				return
			}

			select {
			case e.inbound <- &msg:
			case <-e.done:
				return
			}
		}
	}()
}

// Done returns a channel that closes when shutdown begins.
// To wait for active handlers, wait for [Endpoint.Serve] to return.
func (e *Endpoint) Done() <-chan struct{} { return e.done }

// UnmarshalArgs decodes arguments with the session codec regardless of the physical
// route.
func (e *Endpoint) UnmarshalArgs(msg *Message, args interface{}) error {
	return e.codec.UnmarshalArgs(msg, args)
}

func (e *Endpoint) shutdown(reason error) (closedNow bool, closeErr error) {
	e.closeOnce.Do(func() {
		closedNow = true
		if reason == nil {
			reason = ErrEndpointClosed
		}

		e.lifecycleMu.Lock()
		e.closed = true
		e.closeReason = reason
		e.lifecycleMu.Unlock()
		e.cancel()
		close(e.done)

		if err := e.codec.Close(); err != nil {
			e.lifecycleMu.Lock()
			e.closeErr = errors.Join(e.closeErr, err)
			e.lifecycleMu.Unlock()
		}
	})
	if closedNow {
		e.failAllPending(reason)
	}
	e.lifecycleMu.Lock()
	closeErr = e.closeErr
	e.lifecycleMu.Unlock()
	return closedNow, closeErr
}

// call runs one admitted handler and finishes its span after writing the reply.
func (e *Endpoint) call(fn function, msg *Message) {
	admitted := e.capture(msg)
	caller, role, revision := admitted.caller, admitted.role, admitted.revision
	// The same connection can be reused by a different user while this
	// request is running. Delegation and diagnostics keep its original caller.
	r := Request{Context: msg.Context, Endpoint: e, Session: e.State(), stream: msg.stream, origin: &admitted.caller, revision: revision}
	if msg.ID != 0 && (msg.replySink == nil || admitted.batch || admitted.stream) && e.session.defaultRole != "" {
		r.reply = admitted
	}
	if msg.stream != nil {
		r.PeerID = e.peerID
	}
	if msg.Context == nil {
		var cancel context.CancelFunc
		r.Context, cancel = incomingContext(e.lifetime, msg.BudgetUS, msg.stream != nil)
		defer cancel()
	} else if msg.replySink != nil && msg.stream == nil {
		// A batch child ends independently, without cancelling its siblings.
		ctx, cancel := context.WithCancel(msg.Context)
		defer cancel()
		r.Context = ctx
	}
	e.receive(msg)
	ctx, span := startRPCSpan(e.requestContext(r.Context, caller, msg, role), msg)
	r.Context = ctx
	msg.Context = ctx
	if msg.stream != nil {
		msg.stream.timing = observe.ServerStream(ctx, span)
	}
	defer span.End()
	if msg.Timing != nil {
		defer finishServer(msg)
	}

	result, phase, err := invokeHandler(fn, r, msg)
	if r.reply != nil && !r.reply.batch {
		switch r.reply.state.Swap(replyComplete) {
		case replyWriting:
			defer r.Session.releaseIdentity(r.origin)
		case replyReset:
			msg.Reset = true
			defer e.closeAfterReset()
		}
	}
	ctx = msg.Context
	msg.Func, msg.Args, msg.Result, msg.Error = "", nil, result, nil
	if err != nil {
		msg.Error = wireError(err)
		reportFailure(ctx, phase, msg.Error)
		markRPCError(span, phase)
	}
	if sendErr := e.send(msg); sendErr != nil {
		reportFailure(ctx, phaseSend, &Error{})
		if err == nil {
			markRPCError(span, phaseSend)
		}
	}
}

// Never put the panic value in a reply, log or trace. It can contain arguments.
func invokeHandler(fn function, r Request, msg *Message) (result any, phase callPhase, err error) {
	defer func() {
		if recover() != nil {
			result, phase, err = nil, phasePanic, errors.New("internal RPC error")
		}
	}()
	result, phase, err = fn(r, msg)
	if err == nil && msg.stream != nil {
		if err = msg.stream.finishError(); err != nil {
			result, phase = nil, phaseInvoke
		}
	}
	return result, phase, err
}

// Go starts an asynchronous call. It sends the completed call to done. If
// done is nil, Go allocates a buffered channel. An unbuffered done panics.
func (e *Endpoint) Go(function string, args interface{}, reply interface{}, done chan *rpc.Call) *rpc.Call {
	call, _ := e.goContext(context.Background(), function, args, reply, done, nil, false, nil)
	return call
}

func (e *Endpoint) goContext(ctx context.Context, function string, args interface{}, reply interface{}, done chan *rpc.Call, sent chan struct{}, control bool, body *broadcast.Body) (*rpc.Call, uint64) {
	call := &rpc.Call{}
	call.ServiceMethod = function
	call.Args = args
	call.Reply = reply
	if done == nil {
		done = make(chan *rpc.Call, 10)
	} else {
		if cap(done) == 0 {
			panic("rpc: done channel is unbuffered")
		}
	}
	call.Done = done
	if e.session.identity.retired.Load() {
		if sent != nil {
			close(sent)
		}
		completeCall(call, ErrEndpointClosed)
		return call, 0
	}
	if isControlFunction(function) != control {
		if sent != nil {
			close(sent)
		}
		completeCall(call, errReservedControl)
		return call, 0
	}

	var flight *observe.Flight
	if e.scope != nil && !control {
		ctx, flight = e.outgoing(ctx, function, args)
	}
	msg := &Message{
		Func:      function,
		Args:      args,
		Context:   ctx,
		encoded:   sent,
		Broadcast: body,
	}
	if !control {
		injectRPCTrace(ctx, msg)
	}
	if e.remoteCancel {
		msg.BudgetUS = budgetUS(ctx)
	}

	e.client.mutex.Lock()
	select {
	case <-e.done:
		// shutdown closes done before draining pending calls under this lock.
		e.client.mutex.Unlock()
		msg.FinishEncoding()
		flight.Written()
		flight.Finish(ErrEndpointClosed)
		completeCall(call, ErrEndpointClosed)
		return call, 0
	default:
	}
	e.client.seq++
	msg.ID = e.client.seq
	id := msg.ID
	e.client.pending[id] = pendingCall{call: call, flight: flight, ctx: ctx}
	if flight != nil {
		msg.Timing = flight.Out()
	}
	e.client.mutex.Unlock()

	// The subscription already has one writer per recipient. An ordered
	// broadcast on a negotiated channel has a bounded, cancellable write.
	// Async Go and general-purpose codecs never block their caller.
	if body != nil && sent == nil {
		e.sendPending(msg, call, flight)
	} else {
		go e.sendPending(msg, call, flight)
	}
	return call, id
}

func (e *Endpoint) sendPending(msg *Message, call *rpc.Call, flight *observe.Flight) {
	if flight != nil {
		defer flight.Written()
	}
	defer msg.FinishEncoding()
	if err := e.send(msg); err != nil {
		e.failPendingSend(msg.ID, call, err)
	}
}

// Call invokes the named method and waits for its response. It decodes a
// successful response into reply if reply is non-nil.
func (e *Endpoint) Call(function string, args interface{}, reply interface{}) error {
	call := <-e.Go(function, args, reply, make(chan *rpc.Call, 1)).Done
	return call.Error
}

// CallContext is like [Endpoint.Call], with cancellation controlled by ctx.
// If cancellation wins, a late response does not update reply. Cancellation
// does not establish whether the peer already executed the method.
func (e *Endpoint) CallContext(ctx context.Context, function string, args, reply any) error {
	return e.invoke(ctx, function, args, reply, nil)
}

func (e *Endpoint) invoke(ctx context.Context, function string, args, reply any, body *broadcast.Body) (err error) {
	if e.scope != nil {
		return e.callContext(ctx, function, args, reply, false, body)
	}
	ctx, span := startClientSpan(ctx, function)
	if span != nil {
		defer func() {
			if err != nil {
				markRPCError(span, phaseInvoke)
			}
			span.End()
		}()
	}
	return e.callContext(ctx, function, args, reply, false, body)
}

func (e *Endpoint) callContext(ctx context.Context, function string, args, reply any, control bool, body *broadcast.Body) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	var sent chan struct{}
	if body == nil || !e.remoteCancel {
		sent = make(chan struct{})
	}
	call, id := e.goContext(ctx, function, args, reply, make(chan *rpc.Call, 1), sent, control, body)
	select {
	case result := <-call.Done:
		// A fast response can beat the writer's cancellation cleanup. Do not let a
		// deferred caller cancel close a healthy channel after the peer replied.
		if sent != nil {
			select {
			case <-sent:
			case <-ctx.Done():
			case <-e.lifetime.Done():
			}
		}
		return result.Error
	case <-ctx.Done():
	}
	if p, removed := e.abandon(id, call, true); removed {
		p.flight.Finish(ctx.Err())
		if e.remoteCancel {
			// Wait for ownership of the ordered write slot and the last
			// read of args. Cancel cannot overtake that frame on its channel.
			if sent != nil {
				select {
				case <-sent:
				case <-e.lifetime.Done():
					return ctx.Err()
				}
			}
			e.requestCancel(id, false)
		}
		return ctx.Err()
	}
	// The dispatcher already owns the response. Wait for decoding to finish before
	// returning to the caller.
	return (<-call.Done).Error
}

// InitMeta binds the authenticated peer before the session starts.
func (e *Endpoint) InitMeta(_ drivercontrol.Key, meta EndpointMeta) {
	e.metaMu.Lock()
	e.meta = meta
	e.metaMu.Unlock()
}

func (e *Endpoint) setPrincipalID(id string) {
	e.metaMu.Lock()
	e.meta.PrincipalID = id
	e.metaMu.Unlock()
}

// SetRemoteAddr updates the path without changing the authenticated peer.
func (e *Endpoint) SetRemoteAddr(_ drivercontrol.Key, address string) {
	e.metaMu.Lock()
	e.meta.RemoteAddr = address
	e.metaMu.Unlock()
}

// Meta returns current endpoint metadata.
func (e *Endpoint) Meta() EndpointMeta {
	e.metaMu.RLock()
	defer e.metaMu.RUnlock()
	return e.meta
}
