package rpc

import (
	"io"
	"testing"

	"github.com/v-grabko1999/seagull-rpc/internal/drivercontrol"
)

func TestPeerErrorWaitsForDelivery(t *testing.T) {
	for _, tc := range []struct {
		name                      string
		peer, failWrite, complete bool
	}{
		{"peer", true, false, true},
		{"pooled", false, false, false},
		{"failed write", true, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reg := NewRegistry()
			var codec *codecStub
			BindPeer(reg, "Direct.Send", func(Request, *int, *int) error {
				if tc.failWrite {
					codec.setWriteError(io.ErrClosedPipe)
				}
				return &Error{Code: 409, Msg: "conflict"}
			})
			ep, codec := identityEndpoint(t, reg)
			defer ep.Close()
			codec.reads <- transportRead{msg: Message{Func: streamFin}}
			first := Message{ID: 1, Func: "Direct.Send", Args: 1}
			var complete bool
			if tc.peer {
				complete = ep.ServePeerStream(drivercontrol.Key{}, t.Context(), "sender", reg, nil, codec, &first)
			} else {
				complete = ep.ServeStream(codec, &first)
			}
			if len(codec.writes) == 0 || (<-codec.writes).Func != streamReady {
				t.Fatal("missing stream handshake")
			}
			if !tc.failWrite {
				select {
				case reply := <-codec.writes:
					if reply.Error == nil || reply.Error.Code != 409 {
						t.Fatalf("response = %+v, want conflict", reply)
					}
				default:
					t.Fatal("missing terminal response")
				}
			}
			if complete != tc.complete {
				t.Fatalf("complete = %v, want %v", complete, tc.complete)
			}
		})
	}
}
