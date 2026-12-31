package rpc

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/v-grabko1999/seagull-rpc/telemetry"
)

type resultFailureCodec struct {
	*nonfatalCodec
	cause error
}

func (c *resultFailureCodec) UnmarshalResult(*Message, any) error { return c.cause }

func TestOutgoingFailureReference(t *testing.T) {
	for _, phase := range []callPhase{phaseSend, phaseResult, phaseTransport} {
		t.Run(string(phase), func(t *testing.T) {
			p := &testLogProvider{Provider: telemetry.FromContext(t.Context())}
			ctx := telemetry.WithProvider(t.Context(), p)
			c := &resultFailureCodec{&nonfatalCodec{&codecStub{newTransportStub()}}, errors.New("private cause")}
			if phase == phaseSend {
				c.setWriteError(c.cause)
			}
			ep := NewEndpointWithContext(ctx, c, nil, nil)
			defer ep.Close()
			serveEndpoint(t, ep)
			call := ep.Go("Catalog.Query", "private argument", new(int), nil)
			switch phase {
			case phaseResult:
				req := receiveMessage(t, c.writes)
				c.reads <- transportRead{msg: Message{ID: req.ID, Result: "private result"}}
			case phaseTransport:
				req := receiveMessage(t, c.writes)
				ep.FailCalls([]uint64{req.ID}, c.cause)
			}
			select {
			case result := <-call.Done:
				err := fmt.Errorf("outer: %w", result.Error)
				id := ErrorID(err)
				if !errors.Is(err, c.cause) || !validErrorID(id) {
					t.Fatalf("lost original error or reference: %v, %q", err, id)
				}
				remote := wireError(err)
				if ErrorID(remote.remote()) != id || bytes.Contains([]byte(remote.Msg), []byte("private")) {
					t.Fatalf("unsafe or uncorrelated reply: %+v", remote)
				}
				reportFailure(ctx, phaseResponse, remote)
				logged := p.out.Bytes()
				if bytes.Count(logged, []byte(id)) != 1 || !bytes.Contains(logged, []byte(`"phase":"`+string(phase)+`"`)) || bytes.Contains(logged, []byte("private")) {
					t.Fatalf("unexpected diagnostic: %s", logged)
				}
			case <-time.After(time.Second):
				t.Fatal("failed call did not finish")
			}
		})
	}
}

func TestOutgoingFailureWithoutProvider(t *testing.T) {
	c := &nonfatalCodec{&codecStub{newTransportStub()}}
	cause := errors.New("write failed")
	c.setWriteError(cause)
	ep := NewEndpoint(c, nil)
	defer ep.Close()
	if err := ep.Call("Catalog.Query", nil, nil); err != cause || ErrorID(err) != "" {
		t.Fatalf("unexpected error: %v, reference %q", err, ErrorID(err))
	}
}

func TestIndependentChannelBoundsAbandonedCalls(t *testing.T) {
	c := &codecStub{newTransportStub()}
	ep := NewEndpoint(c, nil)
	defer ep.Close()
	for i := uint64(1); i <= maxAbandonedCalls; i++ {
		ep.client.abandoned[i] = true
	}
	ep.client.seq = maxAbandonedCalls
	// One late reply makes room for exactly one more cancellation.
	if err := ep.serveResponse(&Message{ID: 1}); err != nil {
		t.Fatal(err)
	}
	for i := range 2 {
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() { done <- ep.CallContext(ctx, "Catalog.Query", nil, nil) }()
		receiveMessage(t, c.writes)
		cancel()
		select {
		case err := <-done:
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("call %d: %v", i, err)
			}
		case <-time.After(time.Second):
			t.Fatal("caller stuck during cancellation")
		}
		select {
		case <-ep.Done():
			if i == 0 {
				t.Fatal("session closed even though a late reply freed a slot")
			}
		default:
			if i == 1 {
				t.Fatal("session exceeded the unanswered cancellation limit")
			}
		}
	}
	ep.client.mutex.Lock()
	defer ep.client.mutex.Unlock()
	if len(ep.client.abandoned) != 0 || len(ep.client.pending) != 0 {
		t.Fatal("session retained unanswered calls after shutdown")
	}
}

func TestForwardedCancellationReference(t *testing.T) {
	const id = "0123456789abcdef0123456789abcdef"
	for _, cause := range []error{context.DeadlineExceeded, context.Canceled} {
		local := &reportedError{cause: fmt.Errorf("private: %w", cause), id: id}
		remote := wireError(fmt.Errorf("forwarded: %w", local)).remote()
		if !errors.Is(remote, cause) || ErrorID(remote) != id || remote.Error() != cause.Error() {
			t.Fatalf("forwarded %v as %v (%q)", cause, remote, ErrorID(remote))
		}
	}
}
