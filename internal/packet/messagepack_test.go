package packet_test

import (
	"reflect"
	"testing"

	"github.com/vmihailenco/msgpack/v5"

	. "github.com/v-grabko1999/seagull-rpc/internal/packet/testutil"
	"github.com/v-grabko1999/seagull-rpc/rpc"
)

type nestedArgument struct{ value any }

func (n nestedArgument) NestedRPCValue() any { return n.value }

func TestBatchPreservesEncodedArguments(t *testing.T) {
	type event struct {
		IDs map[uint32][]byte
	}
	want := event{IDs: map[uint32][]byte{12345: {0x00, 0x80, 0xff}}}
	for _, ordered := range []bool{false, true} {
		request := rpc.BatchRequest{OrderedEvents: ordered, Calls: []rpc.BatchOperation{
			{Method: "Inbox.Event", Args: want},
			{Method: "Inbox.Bytes", Args: []byte{0xc0, 0x81, 0x01, 0x02}},
		}}
		wire, err := Marshal(&rpc.Message{ID: 1, Func: rpc.BatchFunction, Args: request})
		if err != nil {
			t.Fatal(err)
		}
		var received rpc.Message
		if err := Unmarshal(wire, &received); err != nil {
			t.Fatal(err)
		}
		var group rpc.BatchRequest
		if err := UnmarshalArgs(&received, &group); err != nil {
			t.Fatal(err)
		}
		if group.OrderedEvents != ordered || len(group.Calls) != 2 {
			t.Fatalf("batch metadata: %#v", group)
		}
		for i, call := range group.Calls {
			if _, ok := call.Args.(msgpack.RawMessage); !ok || call.Method != request.Calls[i].Method {
				t.Fatalf("nested operation %d: %#v", i, call)
			}
			dst := reflect.New(reflect.TypeOf(request.Calls[i].Args))
			nested := &rpc.Message{Func: call.Method, Args: nestedArgument{call.Args}}
			if err := UnmarshalArgs(nested, dst.Interface()); err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(dst.Elem().Interface(), request.Calls[i].Args) {
				t.Fatalf("changed argument %d: %#v", i, dst.Elem().Interface())
			}
		}
	}
}

func TestSharedWireRoundTrip(t *testing.T) {
	want := &rpc.Message{
		ID:   17,
		Func: "Service.Call",
		Args: struct {
			Value string `msgpack:"value"`
		}{Value: "argument"},
		Error: &rpc.Error{Code: 4, Msg: "test"},
	}
	payload, err := Marshal(want)
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	var got rpc.Message
	if err := Unmarshal(payload, &got); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	if got.ID != want.ID || got.Func != want.Func || got.Error == nil || got.Error.Msg != "test" {
		t.Fatalf("wire message = %#v", got)
	}
	var args struct {
		Value string `msgpack:"value"`
	}
	if err := UnmarshalArgs(&got, &args); err != nil {
		t.Fatalf("UnmarshalArgs: %v", err)
	}
	if args.Value != "argument" {
		t.Fatalf("args.Value = %q", args.Value)
	}
}

func TestSharedWireResultValidation(t *testing.T) {
	if err := UnmarshalResult(&rpc.Message{}, new(string)); err == nil {
		t.Fatal("missing result accepted")
	}
	payload, err := Marshal(&rpc.Message{ID: 18, Result: "result"})
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	var message rpc.Message
	if err := Unmarshal(payload, &message); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	var result string
	if err := UnmarshalResult(&message, &result); err != nil {
		t.Fatalf("UnmarshalResult: %v", err)
	}
	if result != "result" {
		t.Fatalf("result = %q", result)
	}
}
