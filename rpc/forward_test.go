package rpc

import (
	"strings"
	"testing"
)

func TestForwardChecksTargetAndPreparesOnce(t *testing.T) {
	registry := NewRegistry()
	Bind(registry, "Room.Send", func(_ Request, q, out *string) error { *out = *q; return nil })
	BindForward(registry, "VirtualRoom.Send", "Room.Send", func(_ Request, q *string) error { *q += "!"; return nil })
	for _, denied := range []string{"", "Room.Send", "VirtualRoom.Send"} {
		codec := &codecStub{newTransportStub()}
		ep := NewEndpointWithPerm(codec, registry, DenyOnly(denied))
		serveEndpoint(t, ep)
		codec.reads <- transportRead{msg: Message{ID: 1, Func: "VirtualRoom.Send", Args: "hello"}}
		m := receiveMessage(t, codec.writes)
		ep.Close()
		if denied != "" {
			if m.Error == nil || !strings.Contains(m.Error.Msg, "forbidden") {
				t.Fatalf("%s: %#v", denied, m)
			}
		} else if m.Error != nil || *m.Result.(*string) != "hello!" {
			t.Fatalf("%#v", m)
		}
	}
}
