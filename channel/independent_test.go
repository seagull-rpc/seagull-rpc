package channel_test

import (
	"context"
	"errors"
	"io"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/v-grabko1999/seagull-rpc/channel"
	"github.com/v-grabko1999/seagull-rpc/client"
	"github.com/v-grabko1999/seagull-rpc/rpc"
	"github.com/v-grabko1999/seagull-rpc/serialization"
	"github.com/v-grabko1999/seagull-rpc/serialization/jsoncodec"
	"github.com/v-grabko1999/seagull-rpc/server"
)

// memoryPipe represents a single in-memory message lane. Both endpoints own
// an independent codec; closing either one terminates the lane.
type memoryPipe struct {
	done chan struct{}
	once sync.Once
}

func newMemoryPipe() *memoryPipe { return &memoryPipe{done: make(chan struct{})} }
func (p *memoryPipe) close()     { p.once.Do(func() { close(p.done) }) }

type memoryCodec struct {
	pipe    *memoryPipe
	session *memoryPipe
	in, out chan []byte
	jsoncodec.Serializer
}

func codecPair(session *memoryPipe) (*memoryCodec, *memoryCodec) {
	p := newMemoryPipe()
	a, b := make(chan []byte, 32), make(chan []byte, 32)
	return &memoryCodec{pipe: p, session: session, in: a, out: b}, &memoryCodec{pipe: p, session: session, in: b, out: a}
}
func (c *memoryCodec) ReadMessage(m *rpc.Message) error {
	var data []byte
	select {
	case data = <-c.in:
	default:
		select {
		case data = <-c.in:
		case <-c.pipe.done:
			select {
			case data = <-c.in:
			default:
				return io.EOF
			}
		case <-c.session.done:
			select {
			case data = <-c.in:
			default:
				return io.EOF
			}
		}
	}
	envelope, err := c.Serializer.Unmarshal(data)
	if err != nil {
		return err
	}
	envelope.ApplyTo(m)
	m.ChannelID = "memory-path"
	return nil
}
func (c *memoryCodec) WriteMessage(m *rpc.Message) error {
	data, err := c.Serializer.Marshal(serialization.EnvelopeFromMessage(m))
	if err != nil {
		return err
	}
	ctx := m.Context
	if ctx == nil {
		ctx = context.Background()
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-c.pipe.done:
		return io.ErrClosedPipe
	case <-c.session.done:
		return io.ErrClosedPipe
	case c.out <- data:
		return nil
	}
}
func (c *memoryCodec) Close() error { c.pipe.close(); return nil }

type memoryConn struct {
	id string
	*memoryCodec
	incoming chan channel.Stream
	remote   chan channel.Stream
	session  *memoryPipe
	cancels  atomic.Int64
}

func memoryConnections(id string) (*memoryConn, *memoryConn) {
	session := newMemoryPipe()
	a, b := codecPair(session)
	as, bs := make(chan channel.Stream, 32), make(chan channel.Stream, 32)
	return &memoryConn{id: id, memoryCodec: a, incoming: as, remote: bs, session: session}, &memoryConn{id: id, memoryCodec: b, incoming: bs, remote: as, session: session}
}
func (c *memoryConn) Close() error { c.session.close(); return c.memoryCodec.Close() }
func (c *memoryConn) Stats() channel.Stats {
	return channel.Stats{ID: c.id, PathID: "memory-path", Transport: "memory", Epoch: 1, Changed: c.session.done}
}
func (c *memoryConn) CancelCall(id rpc.Cancellation) {
	c.cancels.Add(1)
	_ = c.WriteMessage(&rpc.Message{Func: rpc.CancelFunction, Args: id})
}
func (c *memoryConn) OpenStream(ctx context.Context, opts channel.StreamOptions) (channel.Stream, error) {
	a, b := codecPair(c.session)
	own := channel.Stream{Lane: rpc.Lane{Codec: a, Release: func(bool) { _ = a.Close() }}, StreamOptions: opts}
	peer := channel.Stream{Lane: rpc.Lane{Codec: b, Release: func(bool) { _ = b.Close() }}, StreamOptions: opts}
	select {
	case <-ctx.Done():
		_ = a.Close()
		return channel.Stream{}, ctx.Err()
	case <-c.session.done:
		_ = a.Close()
		return channel.Stream{}, io.ErrClosedPipe
	case c.remote <- peer:
		return own, nil
	}
}
func (c *memoryConn) AcceptStream(ctx context.Context) (channel.Stream, error) {
	select {
	case <-ctx.Done():
		return channel.Stream{}, ctx.Err()
	case <-c.session.done:
		return channel.Stream{}, io.EOF
	case stream := <-c.incoming:
		return stream, nil
	}
}

type memoryListener struct {
	next    uint64
	mu      sync.Mutex
	options channel.ServerOptions
	conn    *memoryConn
	closed  bool
}

func (l *memoryListener) Listen(_ context.Context, opts channel.ServerOptions) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.options = opts
	return nil
}
func (l *memoryListener) Close() error {
	l.mu.Lock()
	l.closed = true
	conn := l.conn
	l.mu.Unlock()
	if conn != nil {
		return conn.Close()
	}
	return nil
}

type memoryDialer struct {
	listener *memoryListener
	mu       sync.Mutex
	options  channel.ClientOptions
	conn     *memoryConn
}

func (d *memoryDialer) Start(ctx context.Context, opts channel.ClientOptions) error {
	d.listener.mu.Lock()
	if d.listener.closed {
		d.listener.mu.Unlock()
		return io.ErrClosedPipe
	}
	serverOpts := d.listener.options
	if serverOpts.Authorize == nil || serverOpts.Open == nil {
		d.listener.mu.Unlock()
		return errors.New("listener is not ready")
	}
	d.listener.next++
	serverConn, clientConn := memoryConnections("memory-" + strconv.FormatUint(d.listener.next, 10))
	d.listener.conn = serverConn
	d.listener.mu.Unlock()
	authorization, err := serverOpts.Authorize(ctx, opts.Credentials)
	if err != nil {
		_ = clientConn.Close()
		return err
	}
	serverSession, err := serverOpts.Open(ctx, serverConn, authorization)
	if err != nil {
		if authorization.Cleanup != nil {
			authorization.Cleanup()
		}
		_ = clientConn.Close()
		return err
	}
	clientSession, err := opts.Open(ctx, clientConn, serverOpts.DefaultRole)
	if err != nil {
		serverSession.Close()
		if authorization.Cleanup != nil {
			authorization.Cleanup()
		}
		_ = clientConn.Close()
		return err
	}
	d.mu.Lock()
	d.conn = clientConn
	d.options = opts
	d.mu.Unlock()
	serverSession.Ready()
	clientSession.Ready()
	go func() {
		<-clientConn.session.done
		serverSession.Close()
		clientSession.Close()
		if authorization.Cleanup != nil {
			authorization.Cleanup()
		}
	}()
	return nil
}
func (d *memoryDialer) Reconnect(ctx context.Context) error {
	d.mu.Lock()
	conn, opts := d.conn, d.options
	d.mu.Unlock()
	if conn != nil {
		_ = conn.Close()
	}
	return d.Start(ctx, opts)
}
func (d *memoryDialer) Close() error {
	d.mu.Lock()
	conn := d.conn
	d.mu.Unlock()
	if conn != nil {
		return conn.Close()
	}
	return nil
}

func TestIndependentMemoryChannel(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	listener := new(memoryListener)
	srv, err := server.New(nil, listener)
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	entered, canceled := make(chan struct{}), make(chan struct{})
	serverRegistry := rpc.NewRegistry()
	type text struct{ Value string }
	rpc.Bind(serverRegistry, "Echo.Call", func(_ rpc.Request, q *text, out *text) error { out.Value = q.Value; return nil })
	rpc.Bind(serverRegistry, "Echo.Wait", func(req rpc.Request, _ *struct{}, _ *struct{}) error {
		close(entered)
		<-req.Done()
		close(canceled)
		return req.Err()
	})
	rpc.BindStream(serverRegistry, "Echo.Stream", func(_ rpc.Request, _ *struct{}, r io.Reader, out *text) error {
		b, err := io.ReadAll(r)
		out.Value = string(b)
		return err
	})
	sessions := make(chan *server.Session, 1)
	cleaned := make(chan struct{})
	if err = srv.Start(ctx, server.Config{Registry: serverRegistry, Authorize: func(_ context.Context, b []byte) (server.Authorization, error) {
		if string(b) != "test" {
			return server.Authorization{}, errors.New("invalid credentials")
		}
		return server.Authorization{Cleanup: func() { close(cleaned) }}, nil
	}, OnSession: func(s *server.Session) { sessions <- s }}); err != nil {
		t.Fatal(err)
	}
	clientRegistry := rpc.NewRegistry()
	rpc.Bind(clientRegistry, "Callback.Reply", func(_ rpc.Request, q *text, out *text) error { out.Value = "callback " + q.Value; return nil })
	rpc.BindStream(clientRegistry, "Callback.Stream", func(_ rpc.Request, _ *struct{}, r io.Reader, out *text) error {
		b, err := io.ReadAll(r)
		out.Value = string(b)
		return err
	})
	dialer := &memoryDialer{listener: listener}
	cli, err := client.New(dialer)
	if err != nil {
		t.Fatal(err)
	}
	defer cli.Close()
	if err = cli.Start(ctx, client.Config{Registry: clientRegistry, Credentials: []byte("test")}); err != nil {
		t.Fatal(err)
	}
	ss := <-sessions
	var out text
	if err = cli.Call(ctx, "Echo.Call", text{"hello"}, &out); err != nil || out.Value != "hello" {
		t.Fatalf("call: %+v %v", out, err)
	}
	if err = ss.Call(ctx, "Callback.Reply", text{"hello"}, &out); err != nil || out.Value != "callback hello" {
		t.Fatalf("callback: %+v %v", out, err)
	}
	var wg sync.WaitGroup
	errs := make(chan error, 4)
	for i := 0; i < 4; i++ {
		wg.Go(func() {
			stream, e := cli.OpenStream(ctx, "Echo.Stream", struct{}{})
			if e != nil {
				errs <- e
				return
			}
			if _, e = stream.Write([]byte("stream")); e != nil {
				errs <- e
				return
			}
			var response text
			if e = stream.Result(&response); e != nil {
				errs <- e
				return
			}
			if response.Value != "stream" {
				errs <- errors.New("wrong stream response")
			}
		})
	}
	wg.Wait()
	close(errs)
	for e := range errs {
		t.Error(e)
	}
	reverse, err := ss.OpenStream(ctx, "Callback.Stream", struct{}{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = reverse.Write([]byte("reverse")); err != nil {
		t.Fatal(err)
	}
	if err = reverse.Result(&out); err != nil || out.Value != "reverse" {
		t.Fatalf("reverse stream: %+v %v", out, err)
	}
	callCtx, stop := context.WithCancel(ctx)
	finished := make(chan error, 1)
	go func() { finished <- cli.Call(callCtx, "Echo.Wait", struct{}{}, &struct{}{}) }()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("handler did not start")
	}
	stop()
	select {
	case err := <-finished:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("cancel result: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("call did not cancel")
	}
	select {
	case <-canceled:
	case <-ctx.Done():
		t.Fatal("remote handler did not cancel")
	}
	dialer.mu.Lock()
	conn := dialer.conn
	dialer.mu.Unlock()
	if conn.cancels.Load() == 0 {
		t.Fatal("channel did not receive cancellation")
	}
	stats := cli.Session().Stats()
	if stats.ID != "memory-1" || stats.Transport != "memory" || !stats.HasPath("memory-path") {
		t.Fatalf("stats: %+v", stats)
	}
	if err := cli.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-stats.Changed:
	case <-ctx.Done():
		t.Fatal("stats did not close")
	}
	select {
	case <-ss.Done():
	case <-ctx.Done():
		t.Fatal("server session did not close")
	}
	select {
	case <-cleaned:
	case <-ctx.Done():
		t.Fatal("authorization cleanup did not run")
	}
}
