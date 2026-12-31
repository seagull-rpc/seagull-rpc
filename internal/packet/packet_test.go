package packet_test

import (
	"bytes"
	"encoding/hex"
	"errors"
	"testing"

	"github.com/v-grabko1999/seagull-rpc/internal/broadcast"
	"github.com/v-grabko1999/seagull-rpc/internal/packet"
	"github.com/v-grabko1999/seagull-rpc/rpc"
	"github.com/v-grabko1999/seagull-rpc/serialization"
	"github.com/v-grabko1999/seagull-rpc/serialization/jsoncodec"
	"github.com/v-grabko1999/seagull-rpc/serialization/messagepack"
)

type pass struct{ id string }

func (c pass) ID() string                      { return c.id }
func (pass) Enabled() bool                     { return false }
func (pass) Hash() string                      { return "" }
func (pass) Attempts(int) bool                 { return false }
func (pass) Compress(b []byte) ([]byte, error) { return append([]byte{0}, b...), nil }
func (pass) DecompressLimit(b []byte, n int) ([]byte, error) {
	if len(b) == 0 || b[0] != 0 || len(b)-1 > n {
		return nil, errors.New("invalid")
	}
	return b[1:], nil
}

func TestFormatIndependentBroadcast(t *testing.T) {
	body := &broadcast.Body{Items: []*broadcast.Item{new(broadcast.Item)}}
	for _, f := range []serialization.Serializer{messagepack.Serializer{}, jsoncodec.Serializer{}, messagepack.Serializer{}} {
		m := rpc.Message{ID: 2, Func: "Notify", Args: map[string]int{"value": 42}, Broadcast: body}
		p, b, e := packet.MarshalParts(&m, f, pass{"off"})
		if e != nil {
			t.Fatal(e)
		}
		var out rpc.Message
		if e = packet.Unmarshal(append(p, b...), &out, 1<<20, f, pass{"off"}); e != nil {
			t.Fatal(e)
		}
		var v map[string]int
		if e = f.UnmarshalArgs(&out, &v); e != nil || v["value"] != 42 {
			t.Fatalf("format=%s value=%v err=%v", f.ID(), v, e)
		}
	}
}

type counted struct{ count *int }

func (c counted) ID() string { return "counted" }
func (c counted) Marshal(m serialization.Envelope) ([]byte, error) {
	return messagepack.Serializer{}.Marshal(m)
}
func (c counted) Unmarshal(b []byte) (serialization.Envelope, error) {
	return messagepack.Serializer{}.Unmarshal(b)
}
func (c counted) UnmarshalArgs(m *rpc.Message, v any) error {
	return messagepack.Serializer{}.UnmarshalArgs(m, v)
}
func (c counted) UnmarshalResult(m *rpc.Message, v any) error {
	return messagepack.Serializer{}.UnmarshalResult(m, v)
}
func (c counted) MarshalValue(v any) ([]byte, error) {
	*c.count++
	return messagepack.Serializer{}.MarshalValue(v)
}
func (c counted) RawValue(b []byte) any { return messagepack.Serializer{}.RawValue(b) }

func TestOverlappingBatchCachesItems(t *testing.T) {
	n := 0
	f := counted{&n}
	items := []*broadcast.Item{new(broadcast.Item), new(broadcast.Item), new(broadcast.Item)}
	calls := []rpc.BatchOperation{{Method: "N", Args: "one"}, {Method: "N", Args: "two"}, {Method: "N", Args: "three"}}
	for i := range 2 {
		// The two batches share the middle event, including its value.
		want := calls[i : i+2]
		m := rpc.Message{
			ID: 1, Func: rpc.BatchFunction,
			Args:      rpc.BatchRequest{OrderedEvents: true, Calls: want},
			Broadcast: &broadcast.Body{Items: items[i : i+2]},
		}
		header, body, err := packet.MarshalParts(&m, f, pass{"off"})
		if err != nil {
			t.Fatal(err)
		}
		var out rpc.Message
		if err := packet.Unmarshal(append(header, body...), &out, 1<<20, f, pass{"off"}); err != nil {
			t.Fatal(err)
		}
		var got rpc.BatchRequest
		if err := f.UnmarshalArgs(&out, &got); err != nil {
			t.Fatal(err)
		}
		if !got.OrderedEvents || len(got.Calls) != len(want) {
			t.Fatalf("batch %d: %+v", i, got)
		}
		for j, op := range got.Calls {
			var value string
			if err := f.UnmarshalArgs(&rpc.Message{Func: op.Method, Args: op.Args}, &value); err != nil {
				t.Fatal(err)
			}
			if op.Method != want[j].Method || value != want[j].Args {
				t.Fatalf("batch %d item %d: %s(%q), want %+v", i, j, op.Method, value, want[j])
			}
		}
	}
	if n != 3 {
		t.Fatalf("encoded items %d, want 3", n)
	}
}

func TestMessagePackWireCompatibility(t *testing.T) {
	cases := []struct {
		m    rpc.Message
		want string
	}{
		{rpc.Message{ID: 7, Func: "Echo", Args: map[string]int{"n": 5}}, "0084a26964cf0000000000000007a2666ea44563686fa46172677381a16e05a56572726f72c0"},
		{rpc.Message{ID: 4, Result: "ok"}, "0083a26964cf0000000000000004a6726573756c74a26f6ba56572726f72c0"},
		{rpc.Message{ID: 3, Error: &rpc.Error{Code: 400, Msg: "bad"}}, "0082a26964cf0000000000000003a56572726f7282a4436f6465cd0190a34d7367a3626164"},
	}
	for _, tc := range cases {
		p, b, e := packet.MarshalParts(&tc.m, messagepack.Serializer{}, pass{"off"})
		if e != nil {
			t.Fatal(e)
		}
		want, _ := hex.DecodeString(tc.want)
		if got := append(p, b...); !bytes.Equal(got, want) {
			t.Fatalf("got %x want %x", got, want)
		}
	}
}

func TestMessagePackBroadcastWireCompatibility(t *testing.T) {
	fixtures := []string{"020000000000000007000000000000001e000300006162630083a2666ea44563686fa46172677381a16e05a56572726f72c0", "020000000000000007000000000000001e000300006162630083a2666ead53656167756c6c2e4261746368a46172677382a543616c6c739282a64d6574686f64a34f6e65a44172677381a1760182a64d6574686f64a354776fa44172677381a17602ad4f7264657265644576656e7473c3a56572726f72c0"}
	args := []any{map[string]int{"n": 5}, rpc.BatchRequest{OrderedEvents: true, Calls: []rpc.BatchOperation{{Method: "One", Args: map[string]int{"v": 1}}, {Method: "Two", Args: map[string]int{"v": 2}}}}}
	for i, v := range args {
		body := &broadcast.Body{}
		for range i + 1 {
			body.Items = append(body.Items, new(broadcast.Item))
		}
		m := rpc.Message{ID: 7, Func: "Echo", Args: v, BudgetUS: 30, TraceParent: "abc", Broadcast: body}
		if i == 1 {
			m.Func = rpc.BatchFunction
		}
		p, b, e := packet.MarshalParts(&m, messagepack.Serializer{}, pass{"off"})
		if e != nil {
			t.Fatal(e)
		}
		want, _ := hex.DecodeString(fixtures[i])
		if got := append(p, b...); !bytes.Equal(got, want) {
			t.Fatalf("got %x want %x", got, want)
		}
	}
}

func TestDecoderCannotSetLocalMetadata(t *testing.T) {
	ctx := t.Context()
	called := false
	m := rpc.Message{
		Context: ctx, ChannelID: "local", Broadcast: &broadcast.Body{},
		ReleaseNotification: func() { called = true },
	}
	data := append([]byte{0}, `{"id":9,"fn":"Echo","Context":{},"ChannelID":"remote","Timing":{},"Broadcast":{},"ReleaseNotification":true}`...)
	if err := packet.Unmarshal(data, &m, 1024, jsoncodec.Serializer{}, pass{"off"}); err != nil {
		t.Fatal(err)
	}
	if m.ID != 9 || m.Func != "Echo" {
		t.Fatalf("wire fields were not decoded: %+v", m)
	}
	if m.Context != ctx || m.ChannelID != "local" || m.Timing != nil || m.Broadcast != nil {
		t.Fatal("network supplied local metadata")
	}
	m.ReleaseNotification()
	if !called {
		t.Fatal("local callback changed")
	}
}

func BenchmarkPacketEnvelope(b *testing.B) {
	for _, format := range []serialization.Serializer{messagepack.Serializer{}, jsoncodec.Serializer{}} {
		b.Run(format.ID(), func(b *testing.B) {
			codec := pass{"off"}
			m := rpc.Message{ID: 7, Func: "Echo.Value", Args: map[string]int{"n": 42}}
			_, encoded, err := packet.MarshalParts(&m, format, codec)
			if err != nil {
				b.Fatal(err)
			}
			b.Run("Marshal", func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					if _, _, err := packet.MarshalParts(&m, format, codec); err != nil {
						b.Fatal(err)
					}
				}
			})
			b.Run("Unmarshal", func(b *testing.B) {
				b.ReportAllocs()
				var decoded rpc.Message
				for b.Loop() {
					if err := packet.Unmarshal(encoded, &decoded, 1024, format, codec); err != nil {
						b.Fatal(err)
					}
				}
			})
		})
	}
}
