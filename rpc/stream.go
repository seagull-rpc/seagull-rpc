package rpc

import (
	"context"
	"errors"
	"io"
	"sync"
	"sync/atomic"

	"github.com/v-grabko1999/seagull-rpc/internal/drivercontrol"
	"github.com/v-grabko1999/seagull-rpc/internal/observe"
	"github.com/v-grabko1999/seagull-rpc/telemetry"
)

// Duplex is a bidirectional byte stream.
type Duplex interface {
	io.Reader
	io.Writer
	// CloseWrite signals end of input to the peer while leaving reads available.
	CloseWrite() error
}

// Lane is an exclusive lease on a driver connection or a native stream.
// Opening a stream transfers ownership of the lease to the RPC runtime,
// including on failure.
type Lane struct {
	Codec
	// Release ends the lease. It must be non-nil and is called once, possibly
	// on cancellation while I/O is blocked. A false argument requires discarding
	// the lane. A true argument permits the driver to reuse it.
	Release func(reusable bool)
}

const (
	streamData  = controlFunctionPrefix + "stream.data"
	streamFin   = controlFunctionPrefix + "stream.fin"
	streamReady = controlFunctionPrefix + "stream.ready"

	// BlockSize is the maximum payload in a stream data frame, in bytes.
	BlockSize = 32 << 10
)

// ErrNoStream indicates that an operation needs a stream lane and none is available.
var ErrNoStream = errors.New("RPC: independent stream unavailable")

// TypedStream associates the generated response type with its call.
type TypedStream[T any] struct{ *Stream }

// Result receives the final RPC response as a *T. Like [Stream.Result], it
// closes the sending side and consumes any unread data.
func (s *TypedStream[T]) Result() (*T, error) {
	out := new(T)
	if err := s.Stream.Result(out); err != nil {
		return nil, err
	}
	return out, nil
}

// Stream transfers bytes and a final RPC response for one call.
// One reader and one writer may run simultaneously. Use [Stream.Result] to
// finish an outgoing call or [Stream.Close] to abandon it.
type Stream struct {
	timing         *observe.Stream
	lane           Lane
	ctx            context.Context
	stop           func() bool
	once           sync.Once
	closed         atomic.Bool
	write          sync.Mutex
	sentFin        bool
	read           sync.Mutex
	rest           []byte
	receivedFin    bool
	result         *Message
	allow          func() bool
	incoming       chan Message
	stopUpload     chan struct{} // relay only, does not close the caller’s reply lane
	awaitingResult atomic.Bool
}

func newStream(ctx context.Context, lane Lane) *Stream {
	s := &Stream{ctx: ctx, lane: lane}
	s.stop = context.AfterFunc(ctx, func() { s.release(false) })
	return s
}
func (s *Stream) release(ok bool) {
	s.once.Do(func() { s.closed.Store(true); s.lane.Release(ok) })
}
func (s *Stream) finish(ok bool) {
	if !s.stop() {
		ok = false
	}
	s.release(ok)
}

// Close abandons the call and discards the lane if it is still owned by the
// stream. Calling Close more than once is safe.
func (s *Stream) Close() error { s.finish(false); return nil }

func (s *Stream) send(m *Message) error {
	if s.closed.Load() {
		return io.ErrClosedPipe
	}
	if err := s.ctx.Err(); err != nil {
		return err
	}
	if s.allow != nil && !s.allow() {
		return errors.New("forbidden: stream permission revoked")
	}
	m.Context = s.ctx
	m.Timing = s.timing.Write()
	return s.lane.WriteMessage(m)
}

// Write sends p in blocks of up to [BlockSize] bytes and returns the number
// sent before any error. Writing after [Stream.CloseWrite] returns [io.ErrClosedPipe].
func (s *Stream) Write(p []byte) (int, error) {
	s.write.Lock()
	defer s.write.Unlock()
	if s.sentFin {
		return 0, io.ErrClosedPipe
	}
	n := 0
	for len(p) > 0 {
		k := min(len(p), BlockSize)
		if err := s.send(&Message{Func: streamData, Args: struct{ Data []byte }{p[:k]}}); err != nil {
			return n, err
		}
		p = p[k:]
		n += k
	}
	return n, nil
}

// CloseWrite signals the end of the outgoing bytes. The stream can still
// receive data and the final response. Repeated calls have no effect.
func (s *Stream) CloseWrite() error {
	s.write.Lock()
	defer s.write.Unlock()
	if s.sentFin {
		return nil
	}
	s.sentFin = true
	return s.send(&Message{Func: streamFin})
}

// Read ahead by at most one block so a disconnected caller also cancels a
// handler waiting on Request.Done. Stop at FIN before the next pooled call.
func (s *Stream) receive(ctx context.Context, cancel context.CancelFunc) {
	defer close(s.incoming)
	for {
		var m Message
		if err := s.lane.ReadMessage(&m); err != nil || m.Reset {
			cancel()
			return
		}
		if m.Func == streamFin {
			// Arm before publishing FIN to the handler, so reuse can never
			// race the installation of the lane's sole reader.
			if lane, ok := s.lane.Codec.(interface{ WatchAfterFIN(context.CancelFunc) }); ok {
				lane.WatchAfterFIN(cancel)
			}
		}
		select {
		case <-ctx.Done():
			return
		case s.incoming <- m:
		}
		if m.Func != streamData {
			return
		}
	}
}
func (s *Stream) readFrame(m *Message) error {
	err := s.lane.ReadMessage(m)
	s.timing.Read(m.Timing)
	if err == nil && m.Reset {
		return errUnexpectedReset
	}
	return err
}

func (s *Stream) next(m *Message) error {
	if s.incoming == nil {
		return s.readFrame(m)
	}
	select {
	case value, ok := <-s.incoming:
		if !ok {
			return io.ErrUnexpectedEOF
		}
		*m = value
		s.timing.Read(m.Timing)
		return nil
	case <-s.stopUpload:
		return io.ErrClosedPipe
	case <-s.ctx.Done():
		return s.ctx.Err()
	}
}

// Read reads bytes from the peer. It returns [io.EOF] when the peer finishes
// sending normally. On an outgoing call, use [Stream.Result] for the final
// response.
func (s *Stream) Read(p []byte) (int, error) {
	s.read.Lock()
	defer s.read.Unlock()
	if err := s.ctx.Err(); err != nil {
		return 0, err
	}
	if s.closed.Load() {
		return 0, io.ErrClosedPipe
	}
	if len(p) == 0 {
		return 0, nil
	}
	if s.receivedFin {
		return 0, io.EOF
	}
	if s.allow != nil && !s.allow() {
		return 0, errors.New("forbidden: stream permission revoked")
	}
	if len(s.rest) == 0 {
		var m Message
		if err := s.next(&m); err != nil {
			if s.ctx.Err() != nil {
				return 0, s.ctx.Err()
			}
			if err == io.EOF {
				err = io.ErrUnexpectedEOF
			}
			return 0, err
		}
		if s.allow != nil && !s.allow() {
			return 0, errors.New("forbidden: stream permission revoked")
		}
		switch m.Func {
		case streamData:
			var block struct{ Data []byte }
			if err := s.lane.UnmarshalArgs(&m, &block); err != nil {
				return 0, err
			}
			s.rest = block.Data
			if len(s.rest) == 0 || len(s.rest) > BlockSize {
				return 0, errors.New("invalid stream block")
			}
		case streamFin:
			s.receivedFin = true
			return 0, io.EOF
		case "":
			if m.ID != 1 || s.allow != nil {
				return 0, errors.New("unexpected stream response")
			}
			s.result = &m
			s.receivedFin = true
			if m.Error != nil {
				return 0, m.Error
			}
			return 0, io.EOF
		default:
			return 0, errors.New("unexpected stream frame")
		}
	}
	n := copy(p, s.rest)
	s.rest = s.rest[n:]
	return n, nil
}

// Result closes the sending side, discards unread bytes, and decodes the
// final RPC response into out. If out is nil, it discards a successful
// response. Call Result at most once, on an outgoing stream, after reading
// any bytes the caller needs. It releases the lane before returning.
func (s *Stream) Result(out any) error {
	if s.closed.Load() || s.incoming != nil || !s.awaitingResult.CompareAndSwap(false, true) {
		return io.ErrClosedPipe
	}
	reusable := false
	defer func() { s.finish(reusable) }()
	if err := s.CloseWrite(); err != nil {
		return err
	}
	if _, err := io.Copy(io.Discard, s); err != nil {
		return err
	}
	m := s.result
	if m == nil {
		m = new(Message)
		if err := s.readFrame(m); err != nil {
			return err
		}
	}
	if m.Func != "" || m.ID != 1 {
		return errors.New("missing stream result")
	}
	if m.Error != nil {
		return m.Error
	}
	if out != nil {
		if err := s.lane.UnmarshalResult(m, out); err != nil {
			return err
		}
	}
	reusable = true
	return nil
}

// OpenStream starts a call on an already authenticated, exclusive lane.
func OpenStream(ctx context.Context, lane Lane, method string, request any) (*Stream, error) {
	return openStream(ctx, lane, method, request, nil)
}

// OpenStream associates an exclusive lane with a negotiated session. A
// cancellation can then interrupt a handler even after the caller sent FIN.
func (e *Endpoint) OpenStream(ctx context.Context, lane Lane, method string, request any) (*Stream, error) {
	return openStream(ctx, lane, method, request, e)
}

func openStream(ctx context.Context, lane Lane, method string, request any, e *Endpoint) (*Stream, error) {
	if err := drivercontrol.CheckMethod(method); err != nil {
		lane.Release(false)
		return nil, err
	}
	if e != nil && e.session.identity.retired.Load() {
		lane.Release(false)
		return nil, ErrEndpointClosed
	}
	if method == BatchFunction {
		lane.Release(false)
		return nil, errReservedControl
	}
	var id uint64
	if e != nil {
		if e.scope != nil {
			ctx = e.outgoingContext(observe.Inherit(ctx, e.lifetime), method)
		}
		if e.remoteCancel {
			e.client.mutex.Lock()
			e.client.seq++
			id = e.client.seq
			e.client.mutex.Unlock()
			release := lane.Release
			lane.Release = func(reusable bool) {
				if !reusable {
					e.requestCancel(id, true)
				}
				release(reusable)
			}
		}
	}
	ctx, span := observe.StartStream(ctx, method)
	if span != nil {
		release := lane.Release
		lane.Release = func(ok bool) {
			if !ok {
				markRPCError(span, phaseInvoke)
			}
			span.End()
			release(ok)
		}
	}
	s := newStream(ctx, lane)
	s.timing = observe.ClientStream(ctx, span)
	msg := &Message{ID: 1, Func: method, Args: request}
	if id != 0 {
		msg.StreamID = id
		msg.BudgetUS = budgetUS(ctx)
	}
	injectRPCTrace(ctx, msg)
	if err := s.send(msg); err != nil {
		s.Close()
		return nil, err
	}
	var ready Message
	if err := s.readFrame(&ready); err != nil {
		s.Close()
		return nil, err
	}
	if ready.Func != streamReady {
		s.Close()
		if ready.Error != nil {
			return nil, ready.Error
		}
		return nil, errors.New("missing stream ready")
	}
	return s, nil
}

// BindStream registers a method that receives bytes from its caller.
// The prepare functions run in order before the caller is allowed to send
// stream data. On success, fn fills in the final response.
func BindStream[Q, A any](reg *Registry, method string, fn func(Request, *Q, io.Reader, *A) error, prepare ...func(Request, *Q) error) {
	bindDuplex(reg, method, "input", func(r Request, q *Q, s Duplex, a *A) error {
		return fn(r, q, struct{ io.Reader }{s}, a)
	}, prepare...)
}

// BindDuplex registers a bidirectional streaming method. The prepare
// functions run before stream data is accepted, as in [BindStream].
// Closing either direction leaves the call's final response available.
func BindDuplex[Q, A any](reg *Registry, method string, fn func(Request, *Q, Duplex, *A) error, prepare ...func(Request, *Q) error) {
	bindDuplex(reg, method, "duplex", fn, prepare...)
}

func bindDuplex[Q, A any](reg *Registry, method, mode string, fn func(Request, *Q, Duplex, *A) error, prepare ...func(Request, *Q) error) {
	bind(reg, method, mode, func(r Request, q *Q, a *A) error {
		for _, before := range prepare {
			if err := before(r, q); err != nil {
				return err
			}
		}
		if err := r.stream.send(&Message{Func: streamReady}); err != nil {
			return err
		}
		return fn(r, q, r.stream, a)
	})
}

// ServeStream dispatches first on c, an exclusive lane associated with the
// endpoint. It checks the session's permissions and requires a registered
// stream method. For a pooled lane, a true result permits the driver to
// reuse the lane. The driver must discard it on a false result.
func (e *Endpoint) ServeStream(c Codec, first *Message) bool {
	e.capture(first).stream = true
	method := first.Func
	reg := e.server.registry
	reg.mu.RLock()
	fn, ok := reg.functions[method], reg.streams[method]
	reg.mu.RUnlock()
	if !ok || fn == nil || !e.Allows(method) || first.ID != 1 || first.Reset {
		failure := &Error{Msg: "forbidden: stream method unavailable"}
		if e.scope != nil || telemetry.Enabled(e.lifetime) {
			e.receive(first)
			defer e.traceRejection(first, phasePermission)()
			reportFailure(first.Context, phasePermission, failure)
		}
		_ = c.WriteMessage(&Message{ID: 1, Error: failure})
		return false
	}
	ctx, cancel := incomingContext(e.lifetime, first.BudgetUS, true)
	defer cancel()
	if first.StreamID != 0 {
		key := inboundID{stream: true, id: first.StreamID}
		if err := e.track(key, cancel); err != nil {
			return false
		}
		defer e.untrack(key)
	}
	first.Context = ctx
	e.receive(first)
	s := newStream(ctx, Lane{Codec: c, Release: func(bool) { _ = c.Close() }})
	s.allow = func() bool { return e.Allows(method) }
	defer s.stop()
	defer s.closed.Store(true)
	first.stream = s
	// Start observing disconnects before admission or the reverse stream
	// handshake. The bounded reader stops at FIN, before lane reuse.
	s.incoming = make(chan Message, 1)
	go s.receive(ctx, cancel)
	complete := false
	first.replySink = func(m *Message) error {
		// An auxiliary lane may outlive the authenticated session. Its
		// asynchronous Close can lose a race with a cooperative handler
		// returning ctx.Err(). A dead worker cannot attest to the outcome.
		if e.lifetime.Err() != nil || ctx.Err() == context.Canceled {
			return ErrEndpointClosed
		}
		err := c.WriteMessage(m)
		// A peer lane carries one call. After FIN, even an application
		// error needs the driver's delivery handshake before it can close.
		// A pooled lane with a failed call must still be discarded.
		complete = err == nil && (m.Error == nil || e.peerID != "" && s.receivedFin)
		return err
	}
	e.call(fn, first)
	return complete
}

// Check completion before recording the call result and sending the response.
func (s *Stream) finishError() error {
	if !s.allow() {
		return errors.New("forbidden: stream permission revoked")
	}
	if !s.receivedFin {
		return errors.New("stream handler returned before EOF")
	}
	return nil
}
