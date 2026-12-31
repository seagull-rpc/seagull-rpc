package messagepack_test

import (
	"testing"

	"github.com/v-grabko1999/seagull-rpc/rpc"
	"github.com/v-grabko1999/seagull-rpc/serialization"
	"github.com/v-grabko1999/seagull-rpc/serialization/messagepack"
)

func TestMessagePackValues(t *testing.T) {
	s := messagepack.Serializer{}
	for _, v := range []serialization.Envelope{{ID: 4, Func: "Echo", Args: map[string]int{"n": 7}}, {ID: 5, Result: map[string]string{"v": "ok"}}} {
		data, err := s.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		envelope, err := s.Unmarshal(data)
		if err != nil {
			t.Fatal(err)
		}
		var m rpc.Message
		envelope.ApplyTo(&m)
		if m.ID != v.ID || m.Func != v.Func {
			t.Fatalf("message: %+v", m)
		}
		if v.Func != "" {
			var q map[string]int
			if err = s.UnmarshalArgs(&m, &q); err != nil || q["n"] != 7 {
				t.Fatalf("args=%v err=%v", q, err)
			}
		} else {
			var out map[string]string
			if err = s.UnmarshalResult(&m, &out); err != nil || out["v"] != "ok" {
				t.Fatalf("result=%v err=%v", out, err)
			}
		}
	}
}
