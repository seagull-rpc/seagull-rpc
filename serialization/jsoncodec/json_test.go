package jsoncodec_test

import (
	"bytes"
	"encoding/json"
	"testing"

	"github.com/v-grabko1999/seagull-rpc/rpc"
	"github.com/v-grabko1999/seagull-rpc/serialization"
	"github.com/v-grabko1999/seagull-rpc/serialization/jsoncodec"
)

func TestEnvelopeAndValues(t *testing.T) {
	s := jsoncodec.Serializer{}
	m := serialization.Envelope{ID: 18446744073709551615, StreamID: 17, Func: "Test", Args: map[string]any{"n": 42}, Error: &rpc.Error{Code: 400, Msg: "bad", Field: "n"}}
	data, err := s.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	for _, part := range [][]byte{[]byte(`"id":18446744073709551615`), []byte(`"stream_id":17`), []byte(`"Code":400`), []byte(`"Msg":"bad"`), []byte(`"Field":"n"`)} {
		if !bytes.Contains(data, part) {
			t.Fatalf("missing %s in %s", part, data)
		}
	}
	envelope, err := s.Unmarshal(data)
	if err != nil {
		t.Fatal(err)
	}
	if envelope.ID != m.ID || envelope.StreamID != 17 || envelope.Error == nil || envelope.Error.Field != "n" {
		t.Fatalf("decoded %+v", envelope)
	}
	var out rpc.Message
	envelope.ApplyTo(&out)
	var args struct {
		N int `json:"n"`
	}
	if err = s.UnmarshalArgs(&out, &args); err != nil || args.N != 42 {
		t.Fatalf("args=%+v err=%v", args, err)
	}
	var check map[string]any
	if err = json.Unmarshal(data, &check); err != nil {
		t.Fatal(err)
	}
}
func TestBatchNestedValues(t *testing.T) {
	s := jsoncodec.Serializer{}
	m := serialization.Envelope{ID: 1, Func: rpc.BatchFunction, Args: rpc.BatchRequest{Calls: []rpc.BatchOperation{{Method: "Echo", Args: map[string]int{"n": 3}}}}}
	b, e := s.Marshal(m)
	if e != nil {
		t.Fatal(e)
	}
	envelope, e := s.Unmarshal(b)
	if e != nil {
		t.Fatal(e)
	}
	var received rpc.Message
	envelope.ApplyTo(&received)
	var batch rpc.BatchRequest
	if e = s.UnmarshalArgs(&received, &batch); e != nil || len(batch.Calls) != 1 {
		t.Fatalf("batch=%+v err=%v", batch, e)
	}
}

func TestNullErrorsAndBatchResult(t *testing.T) {
	s := jsoncodec.Serializer{}
	msg := serialization.Envelope{ID: 1, Result: rpc.BatchResponse{Results: []rpc.BatchResult{{Result: uint64(9007199254740993)}, {Error: &rpc.Error{Code: 400, Msg: "bad", Field: "n"}}}}}
	data, err := s.Marshal(msg)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(data, []byte(`"error":null`)) {
		t.Fatalf("missing null outer error: %s", data)
	}
	envelope, err := s.Unmarshal(data)
	if err != nil {
		t.Fatal(err)
	}
	var out rpc.Message
	envelope.ApplyTo(&out)
	var batch rpc.BatchResponse
	if err = s.UnmarshalResult(&out, &batch); err != nil || len(batch.Results) != 2 || batch.Results[1].Error == nil || batch.Results[1].Error.Code != 400 {
		t.Fatalf("batch=%+v err=%v", batch, err)
	}
	var number uint64
	if err = s.UnmarshalResult(&rpc.Message{Result: batch.Results[0].Result}, &number); err != nil || number != 9007199254740993 {
		t.Fatalf("number=%d err=%v", number, err)
	}
}
