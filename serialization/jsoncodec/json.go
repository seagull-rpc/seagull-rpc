// Package jsoncodec demonstrates an application-supplied RPC serialization format.
//
// It follows [encoding/json] conventions. Byte slices become base64 strings,
// maps need JSON-compatible keys, and cyclic graphs fail to encode.
// Numbers are JSON numbers, so JavaScript consumers must not assume integer
// precision above 2^53-1. Batch items remain raw until their Go type is known.
// A missing error is null. An error contains Code and Msg, and may include
// Field and ErrorID.
// This example is not wire-compatible with the default MessagePack format.
package jsoncodec

import (
	"encoding/json"
	"errors"

	"github.com/v-grabko1999/seagull-rpc/rpc"
	"github.com/v-grabko1999/seagull-rpc/serialization"
)

// Serializer encodes RPC envelopes as JSON. Its zero value is ready to use.
// Both ends of the channel must agree on the format.
type Serializer struct{}

// ID returns "json", the format identifier used during negotiation.
func (Serializer) ID() string { return "json" }

type wireError struct {
	ErrorID string `json:"ErrorID,omitempty"`
	Code    int
	Msg     string
	Field   string `json:",omitempty"`
}

type envelope struct {
	ID          uint64          `json:"id,omitempty"`
	Func        string          `json:"fn,omitempty"`
	Args        json.RawMessage `json:"args,omitempty"`
	Result      json.RawMessage `json:"result,omitempty"`
	Error       *wireError      `json:"error"`
	TraceParent string          `json:"traceparent,omitempty"`
	TraceState  string          `json:"tracestate,omitempty"`
	BudgetUS    int64           `json:"budget_us,omitempty"`
	Reset       bool            `json:"reset,omitempty"`
	StreamID    uint64          `json:"stream_id,omitempty"`
}

// Marshal encodes m as a JSON envelope.
func (Serializer) Marshal(m serialization.Envelope) ([]byte, error) {
	var w envelope
	w.ID = m.ID
	w.Func = m.Func
	w.TraceParent = m.TraceParent
	w.TraceState = m.TraceState
	w.BudgetUS = m.BudgetUS
	w.StreamID = m.StreamID
	w.Reset = m.Reset
	if m.Error != nil {
		w.Error = &wireError{Code: m.Error.Code, Msg: m.Error.Msg, Field: m.Error.Field, ErrorID: m.Error.ErrorID}
	}
	var err error
	if m.Args != nil {
		w.Args, err = json.Marshal(m.Args)
		if err != nil {
			return nil, err
		}
	}
	if m.Result != nil {
		w.Result, err = json.Marshal(m.Result)
		if err != nil {
			return nil, err
		}
	}
	return json.Marshal(w)
}

// Unmarshal reads a JSON envelope from data. It leaves arguments and
// results encoded for [Serializer.UnmarshalArgs] and [Serializer.UnmarshalResult].
func (Serializer) Unmarshal(data []byte) (serialization.Envelope, error) {
	var w envelope
	if err := json.Unmarshal(data, &w); err != nil {
		return serialization.Envelope{}, err
	}
	m := serialization.Envelope{
		ID: w.ID, Func: w.Func, TraceParent: w.TraceParent, TraceState: w.TraceState,
		BudgetUS: w.BudgetUS, StreamID: w.StreamID, Reset: w.Reset,
	}
	if len(w.Args) > 0 {
		m.Args = w.Args
	}
	if len(w.Result) > 0 {
		m.Result = w.Result
	}
	if w.Error != nil {
		m.Error = &rpc.Error{Code: w.Error.Code, Msg: w.Error.Msg, Field: w.Error.Field, ErrorID: w.Error.ErrorID}
	}
	return m, nil
}

// UnmarshalArgs decodes the request into the supplied pointer. For a batch,
// each operation retains its encoded argument until the method is known.
func (Serializer) UnmarshalArgs(m *rpc.Message, v any) error {
	if m.Func == rpc.BatchFunction {
		if batch, ok := v.(*rpc.BatchRequest); ok {
			if raw, ok := m.Args.(json.RawMessage); ok {
				return decodeBatch(raw, batch)
			}
		}
	}
	return decode(m.Args, v)
}

func decodeBatch(raw json.RawMessage, batch *rpc.BatchRequest) error {
	var wire struct {
		Calls []struct {
			Method string
			Args   json.RawMessage
		}
		OrderedEvents bool
	}
	if err := json.Unmarshal(raw, &wire); err != nil {
		return err
	}
	batch.OrderedEvents = wire.OrderedEvents
	batch.Calls = make([]rpc.BatchOperation, len(wire.Calls))
	for i, op := range wire.Calls {
		batch.Calls[i].Method = op.Method
		if op.Args != nil {
			batch.Calls[i].Args = op.Args
		}
	}
	return nil
}

func decodeBatchResult(raw json.RawMessage, batch *rpc.BatchResponse) error {
	var wire struct {
		Results []struct {
			Result json.RawMessage
			Error  *rpc.Error
		}
	}
	if err := json.Unmarshal(raw, &wire); err != nil {
		return err
	}
	batch.Results = make([]rpc.BatchResult, len(wire.Results))
	for i, result := range wire.Results {
		batch.Results[i].Error = result.Error
		if result.Result != nil {
			batch.Results[i].Result = result.Result
		}
	}
	return nil
}

// UnmarshalResult decodes the reply into the supplied pointer. It returns
// an error if the envelope has no result.
func (Serializer) UnmarshalResult(m *rpc.Message, v any) error {
	if m.Result == nil {
		return errors.New("missing result")
	}
	if batch, ok := v.(*rpc.BatchResponse); ok {
		if raw, ok := m.Result.(json.RawMessage); ok {
			return decodeBatchResult(raw, batch)
		}
	}
	return decode(m.Result, v)
}

func decode(value, dest any) error {
	if value == nil {
		return nil
	}
	switch v := value.(type) {
	case json.RawMessage:
		return json.Unmarshal(v, dest)
	case interface{ NestedRPCValue() any }:
		return roundtrip(v.NestedRPCValue(), dest)
	default:
		return roundtrip(v, dest)
	}
}

func roundtrip(v, dest any) error {
	b, e := json.Marshal(v)
	if e != nil {
		return e
	}
	return json.Unmarshal(b, dest)
}
