package rpc

import (
	"context"
	"errors"
	"io"
	"net/rpc"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/v-grabko1999/seagull-rpc/internal/drivercontrol"
)

type transportRead struct {
	msg Message
	err error
}

type transportStub struct {
	reads  chan transportRead
	writes chan Message
	closed chan struct{}
	once   sync.Once

	mu       sync.RWMutex
	writeErr error
}

func newTransportStub() *transportStub {
	return &transportStub{
		reads:  make(chan transportRead, 32),
		writes: make(chan Message, 64),
		closed: make(chan struct{}),
	}
}

func (t *transportStub) ReadMessage(msg *Message) error {
	select {
	case read := <-t.reads:
		if read.err != nil {
			return read.err
		}
		*msg = read.msg
		return nil
	case <-t.closed:
		return io.ErrClosedPipe
	}
}

func (t *transportStub) WriteMessage(msg *Message) error {
	t.mu.RLock()
	err := t.writeErr
	t.mu.RUnlock()
	if err != nil {
		return err
	}
	copy := *msg
	select {
	case t.writes <- copy:
		return nil
	case <-t.closed:
		return io.ErrClosedPipe
	}
}

func (t *transportStub) Close() error {
	t.once.Do(func() { close(t.closed) })
	return nil
}

func (t *transportStub) setWriteError(err error) {
	t.mu.Lock()
	t.writeErr = err
	t.mu.Unlock()
}

type codecStub struct{ *transportStub }

func (c *codecStub) UnmarshalArgs(msg *Message, args interface{}) error {
	if nested, ok := msg.Args.(interface{ NestedRPCValue() any }); ok {
		return assignTestValue(args, nested.NestedRPCValue())
	}
	return assignTestValue(args, msg.Args)
}

func (c *codecStub) UnmarshalResult(msg *Message, result interface{}) error {
	if nested, ok := msg.Result.(interface{ NestedRPCValue() any }); ok {
		return assignTestValue(result, nested.NestedRPCValue())
	}
	return assignTestValue(result, msg.Result)
}

func assignTestValue(dst, src interface{}) error {
	if src == nil {
		return nil
	}
	dstValue := reflect.ValueOf(dst)
	if dstValue.Kind() != reflect.Ptr || dstValue.IsNil() {
		return errors.New("destination must be a non-nil pointer")
	}
	srcValue := reflect.ValueOf(src)
	if !srcValue.Type().AssignableTo(dstValue.Elem().Type()) {
		return errors.New("source type is not assignable")
	}
	dstValue.Elem().Set(srcValue)
	return nil
}

func serveEndpoint(t *testing.T, endpoint *Endpoint) <-chan error {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- endpoint.Serve() }()
	return done
}

func receiveMessage(t *testing.T, messages <-chan Message) Message {
	t.Helper()
	select {
	case msg := <-messages:
		return msg
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for a transport message")
		return Message{}
	}
}

func TestEndpointParentCancellation(t *testing.T) {
	ctx, cancel := context.WithCancelCause(t.Context())
	defer cancel(nil)
	c := &codecStub{newTransportStub()}
	ep := NewEndpointWithContext(ctx, c, nil, nil)
	defer ep.Close()
	done := serveEndpoint(t, ep)

	// Wait for Serve to handle an input. The next read blocks until Close.
	c.reads <- transportRead{msg: Message{ID: 1, Func: "Missing.Method"}}
	receiveMessage(t, c.writes)
	cause := errors.New("session canceled")
	cancel(cause)
	select {
	case err := <-done:
		if !errors.Is(err, cause) {
			t.Fatalf("Serve returned %v, want %v", err, cause)
		}
	case <-time.After(time.Second):
		t.Fatal("Serve did not stop after parent cancellation")
	}
	select {
	case <-ep.Done():
	default:
		t.Fatal("Serve returned without signaling completion")
	}
	select {
	case <-c.closed:
	default:
		t.Fatal("Serve returned without closing the codec")
	}
}

func TestEndpointUnknownCorrelatedControlReturnsPrimaryError(t *testing.T) {
	primary := &codecStub{newTransportStub()}
	endpoint := NewEndpoint(primary, nil)
	serveDone := serveEndpoint(t, endpoint)
	primary.reads <- transportRead{msg: Message{ID: 19, Func: "_seagull.control.unknown"}}
	response := receiveMessage(t, primary.writes)
	if response.ID != 19 || response.Error == nil || response.Error.Msg == "" {
		t.Fatalf("unknown control response = %#v", response)
	}
	select {
	case err := <-serveDone:
		t.Fatalf("unknown correlated control terminated endpoint: %v", err)
	default:
	}
	_ = endpoint.Close()
	<-serveDone
}

func TestEndpointControlHandlerUsesPrimaryCodecAndCorrelatedResponse(t *testing.T) {
	primary := &codecStub{newTransportStub()}
	endpoint := NewEndpoint(primary, nil)
	if err := endpoint.Controls(drivercontrol.Key{}).SetHandler("Service.NotControl", func(*Message) {}); err == nil {
		t.Fatal("control handler without reserved prefix accepted")
	}
	if err := endpoint.Controls(drivercontrol.Key{}).Send("Service.NotControl", "args"); err == nil {
		t.Fatal("control send without reserved prefix accepted")
	}
	if err := endpoint.Controls(drivercontrol.Key{}).Reply(&Message{Func: controlFunctionPrefix + "echo"}, "result", nil); err == nil {
		t.Fatal("zero control response ID accepted")
	}

	handled := make(chan error, 1)
	if err := endpoint.Controls(drivercontrol.Key{}).SetHandler("_seagull.control.echo", func(msg *Message) {
		var value string
		if err := endpoint.UnmarshalArgs(msg, &value); err != nil {
			handled <- err
			return
		}
		handled <- endpoint.Controls(drivercontrol.Key{}).Reply(msg, value+"-response", nil)
	}); err != nil {
		t.Fatalf("SetControlHandler: %v", err)
	}
	serveDone := serveEndpoint(t, endpoint)
	primary.reads <- transportRead{msg: Message{ID: 27, Func: "_seagull.control.echo", Args: "request"}}
	if err := <-handled; err != nil {
		t.Fatalf("control handler: %v", err)
	}
	response := receiveMessage(t, primary.writes)
	if response.ID != 27 || response.Result != "request-response" {
		t.Fatalf("control response = %#v", response)
	}

	_ = endpoint.Close()
	select {
	case <-endpoint.Done():
	case <-time.After(time.Second):
		t.Fatal("Done did not close with Endpoint")
	}
	<-serveDone
}

func TestEndpointReadFailureIsTerminal(t *testing.T) {
	codec := &codecStub{newTransportStub()}
	endpoint := NewEndpoint(codec, nil)
	done := serveEndpoint(t, endpoint)
	call := endpoint.Go("Service.Pending", "request", nil, make(chan *rpc.Call, 1))
	_ = receiveMessage(t, codec.writes)
	reason := errors.New("read interrupted")
	codec.reads <- transportRead{err: reason}
	select {
	case err := <-done:
		if !errors.Is(err, reason) {
			t.Fatalf("Serve: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Serve did not return")
	}
	select {
	case completed := <-call.Done:
		if !errors.Is(completed.Error, reason) {
			t.Fatalf("pending call: %v", completed.Error)
		}
	case <-time.After(time.Second):
		t.Fatal("pending call did not complete")
	}
	if err := endpoint.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-call.Done:
		t.Fatal("call completed twice")
	default:
	}
}
