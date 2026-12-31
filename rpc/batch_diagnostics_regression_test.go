package rpc

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"
)

type gatedBatchCodec struct {
	*codecStub
	entered, resume chan struct{}
	panicDecode     bool
}

func (c *gatedBatchCodec) UnmarshalArgs(msg *Message, out any) error {
	if _, ok := out.(*BatchRequest); ok {
		if c.panicDecode {
			panic("private-panic-value")
		}
		close(c.entered)
		<-c.resume
	}
	return c.codecStub.UnmarshalArgs(msg, out)
}

func TestBatchAdmissionIdentityAndSafePanic(t *testing.T) {
	for _, tc := range []struct {
		name                  string
		identity, panicDecode bool
	}{
		{name: "identity changed", identity: true},
		{name: "ordinary value changed"},
		{name: "decoder panic", panicDecode: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			codec := &gatedBatchCodec{codecStub: &codecStub{newTransportStub()}, entered: make(chan struct{}), resume: make(chan struct{}), panicDecode: tc.panicDecode}
			registry := NewRegistry()
			var invoked atomic.Int32
			Bind(registry, "Example.Call", func(Request, *string, *string) error { invoked.Add(1); return nil })
			e := NewEndpoint(codec, registry)
			defer e.Close()
			first := "user-one"
			if err := e.session.applyState(Change{Key: roleKey, Value: "reader", Revision: 1}, &first); err != nil {
				t.Fatal(err)
			}
			msg := &Message{ID: 1, Func: BatchFunction, Context: context.Background(), Args: BatchRequest{Calls: []BatchOperation{{Method: "Example.Call", Args: "value"}}}}
			done := make(chan struct{})
			go func() { defer close(done); e.serveBatch(msg) }()
			if !tc.panicDecode {
				<-codec.entered
				change := Change{Key: "locale", Value: "uk", Revision: 2}
				var principal *string
				if tc.identity {
					change.Key, change.Value = roleKey, "reader"
					next := "user-two"
					principal = &next
				}
				if err := e.session.applyState(change, principal); err != nil {
					t.Fatal(err)
				}
				close(codec.resume)
			}
			<-done
			response := receiveMessage(t, codec.writes)
			if tc.panicDecode {
				if response.Error == nil || strings.Contains(response.Error.Msg, "private-panic-value") {
					t.Fatalf("panic response: %+v", response.Error)
				}
			} else if tc.identity {
				if response.Error == nil || response.Error.Code != 403 || invoked.Load() != 0 {
					t.Fatalf("identity change accepted: %+v, called=%d", response.Error, invoked.Load())
				}
			} else if response.Error != nil || invoked.Load() != 1 {
				t.Fatalf("ordinary change rejected: %+v, called=%d", response.Error, invoked.Load())
			}
		})
	}
}
