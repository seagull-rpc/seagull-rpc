package rpc

import (
	"bytes"
	"log/slog"
	"testing"

	"github.com/v-grabko1999/seagull-rpc/telemetry"
)

type testLogProvider struct {
	telemetry.Provider
	out bytes.Buffer
}

func (p *testLogProvider) Logger(string) telemetry.Logger {
	return slog.New(slog.NewJSONHandler(&p.out, nil))
}

func TestEarlyFailuresWithIndependentProvider(t *testing.T) {
	for name, perm := range map[string]*Permission{"permission": AllowOnly(), "unknown": nil} {
		t.Run(name, func(t *testing.T) {
			p := &testLogProvider{Provider: telemetry.FromContext(t.Context())}
			codec := &codecStub{newTransportStub()}
			ep := NewEndpointWithContext(telemetry.WithProvider(t.Context(), p), codec, NewRegistry(), perm)
			defer ep.Close()
			if err := ep.serveRequest(&Message{Func: "Raw.Untrusted", ID: 2, Args: "private input"}); err != nil {
				t.Fatal(err)
			}
			select {
			case reply := <-codec.writes:
				if reply.Error == nil || !validErrorID(reply.Error.ErrorID) || !bytes.Contains(p.out.Bytes(), []byte(reply.Error.ErrorID)) {
					t.Fatalf("reply without error reference: %v", reply.Error)
				}
			default:
				t.Fatal("no reply")
			}
			if !bytes.Contains(p.out.Bytes(), []byte("RPC error")) || bytes.Contains(p.out.Bytes(), []byte("private input")) || bytes.Contains(p.out.Bytes(), []byte("Raw.Untrusted")) {
				t.Fatalf("unexpected diagnostic: %s", p.out.String())
			}
		})
	}
}
