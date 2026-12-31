package rpc

import (
	"bytes"
	"errors"
	"testing"

	"github.com/v-grabko1999/seagull-rpc/telemetry"
)

type nonfatalCodec struct{ *codecStub }

func (*nonfatalCodec) FatalWriteError(error) bool { return false }
func TestPermissionReplySendFailureIsReported(t *testing.T) {
	c := &nonfatalCodec{&codecStub{newTransportStub()}}
	c.setWriteError(errors.New("write failed"))
	p := &testLogProvider{Provider: telemetry.FromContext(t.Context())}
	e := NewEndpointWithContext(telemetry.WithProvider(t.Context(), p), c, nil, AllowOnly())
	defer e.Close()
	if err := e.serveRequest(&Message{ID: 1, Func: "Item.Save"}); err != nil {
		t.Fatal(err)
	}
	for _, phase := range []string{"permission", "send"} {
		if bytes.Count(p.out.Bytes(), []byte(`"phase":"`+phase+`"`)) != 1 {
			t.Fatalf("expected one %s failure in %s", phase, p.out.String())
		}
	}
	select {
	case <-e.Done():
		t.Fatal("nonfatal send failure closed endpoint")
	default:
	}
}
