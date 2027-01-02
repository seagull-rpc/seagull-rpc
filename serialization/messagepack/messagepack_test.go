package messagepack_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"math"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/vmihailenco/msgpack/v5"

	"github.com/seagull-rpc/seagull-rpc/rpc"
	"github.com/seagull-rpc/seagull-rpc/serialization"
	"github.com/seagull-rpc/seagull-rpc/serialization/messagepack"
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

type exactJSON struct{ raw string }

func (v *exactJSON) MarshalJSON() ([]byte, error) { return []byte(v.raw), nil }
func (v *exactJSON) UnmarshalJSON(raw []byte) error {
	v.raw = string(raw)
	return nil
}
func (v exactJSON) MarshalBinary() ([]byte, error) {
	return nil, errors.New("unexpected MarshalBinary")
}
func (v *exactJSON) UnmarshalBinary([]byte) error { return errors.New("unexpected UnmarshalBinary") }

func TestJSONValuesUseTextThroughoutMessagePack(t *testing.T) {
	type Inner struct {
		Exact exactJSON `msgpack:"exact"`
	}
	type Values struct {
		Inner
		Pointer *exactJSON
		List    []exactJSON
		Map     map[int]*exactJSON
		Raw     json.RawMessage
		When    time.Time
	}
	value := exactJSON{raw: "9007199254740993"}
	want := Values{Inner: Inner{value}, Pointer: &value, List: []exactJSON{value},
		Map: map[int]*exactJSON{42: &value, 43: nil}, Raw: json.RawMessage(`{"ok":true}`),
		When: time.Unix(1234, 0).UTC()}
	s := messagepack.Serializer{}
	data, err := s.MarshalValue(want)
	if err != nil {
		t.Fatal(err)
	}
	var wire struct {
		Exact string `msgpack:"exact"`
		List  []string
		Raw   []byte
		When  time.Time
	}
	if err := msgpack.Unmarshal(data, &wire); err != nil {
		t.Fatal(err)
	}
	if wire.Exact != value.raw || !slices.Equal(wire.List, []string{value.raw}) ||
		!bytes.Equal(wire.Raw, want.Raw) || !wire.When.Equal(want.When) {
		t.Fatalf("wire = %+v", wire)
	}
	// A batch must retain raw map keys and JSON strings until the reply type is known.
	packed, err := s.Marshal(serialization.Envelope{ID: 1, Result: rpc.BatchResponse{
		Results: []rpc.BatchResult{{Result: want}},
	}})
	if err != nil {
		t.Fatal(err)
	}
	reply, err := s.Unmarshal(packed)
	if err != nil {
		t.Fatal(err)
	}
	var batch rpc.BatchResponse
	if err := s.UnmarshalResult(&rpc.Message{Result: reply.Result}, &batch); err != nil {
		t.Fatal(err)
	}
	var got Values
	if err := s.UnmarshalResult(&rpc.Message{Result: batch.Results[0].Result}, &got); err != nil {
		t.Fatal(err)
	}
	got.When = got.When.UTC()
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("decoded %+v, want %+v", got, want)
	}
	if _, err := s.MarshalValue(exactJSON{raw: "invalid"}); err == nil || !strings.Contains(err.Error(), "invalid JSON") {
		t.Fatalf("invalid JSON: %v", err)
	}
	binary, err := msgpack.Marshal([]byte(value.raw))
	if err != nil {
		t.Fatal(err)
	}
	if err := s.UnmarshalArgs(&rpc.Message{Args: binary}, new(exactJSON)); err == nil || !strings.Contains(err.Error(), "expected JSON text") {
		t.Fatalf("legacy binary: %v", err)
	}
}

func TestJSONOmitEmptyPrivateFields(t *testing.T) {
	type Quote struct {
		Price exactJSON `msgpack:",omitempty"`
	}
	s := messagepack.Serializer{}
	for _, test := range []struct {
		price  string
		fields int
	}{{"42", 1}, {"", 0}} {
		raw, err := s.MarshalValue(Quote{Price: exactJSON{raw: test.price}})
		if err != nil {
			t.Fatal(err)
		}
		var fields map[string]string
		if err := msgpack.Unmarshal(raw, &fields); err != nil || len(fields) != test.fields || fields["Price"] != test.price {
			t.Fatalf("price %q: fields=%v error=%v", test.price, fields, err)
		}
	}
}

func TestFloatWidthsDecodeWithoutOverflow(t *testing.T) {
	type ratio float32
	s := messagepack.Serializer{}
	for _, test := range []struct {
		input any
		want  float64
	}{
		{int32(-2), -2},
		{uint64(math.MaxUint64), float64(math.MaxUint64)},
		{float32(1.25), 1.25},
		{1.0000002, 1.0000002},
		{math.MaxFloat32, math.MaxFloat32},
		{math.Inf(1), math.Inf(1)},
		{math.Inf(-1), math.Inf(-1)},
		{math.NaN(), math.NaN()},
	} {
		raw, err := msgpack.Marshal(map[string]any{"One": test.input, "Many": []any{nil, test.input}})
		if err != nil {
			t.Fatal(err)
		}
		var got struct {
			One  *ratio
			Many []*ratio
		}
		err = s.UnmarshalArgs(&rpc.Message{Args: raw}, &got)
		equal := func(v *ratio) bool {
			return v != nil && (*v == ratio(test.want) || math.IsNaN(test.want) && math.IsNaN(float64(*v)))
		}
		if err != nil || !equal(got.One) || len(got.Many) != 2 || got.Many[0] != nil || !equal(got.Many[1]) {
			t.Errorf("input %v: got %+v, %v", test.input, got, err)
		}
	}
	for _, n := range []float64{math.Nextafter(math.MaxFloat32, math.Inf(1)), -1e300} {
		raw, err := msgpack.Marshal(n)
		if err != nil {
			t.Fatal(err)
		}
		if err := s.UnmarshalResult(&rpc.Message{Result: raw}, new(float32)); err == nil || !strings.Contains(err.Error(), "outside the float32 range") {
			t.Errorf("float32 overflow for %g: %v", n, err)
		}
		var wide float64
		if err := s.UnmarshalResult(&rpc.Message{Result: raw}, &wide); err != nil || wide != n {
			t.Errorf("float64 %g: got %g, %v", n, wide, err)
		}
	}
}
