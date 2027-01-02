// Package messagepack implements the standard Seagull MessagePack serializer.
package messagepack

import (
	"errors"

	"github.com/vmihailenco/msgpack/v5"

	"github.com/seagull-rpc/seagull-rpc/rpc"
	"github.com/seagull-rpc/seagull-rpc/serialization"
)

// Serializer encodes Seagull messages as MessagePack. Its zero value is ready to use.
type Serializer struct{}

// ID returns "msgpack", the format identifier used during negotiation.
func (Serializer) ID() string { return "msgpack" }

type wireMessage struct {
	ID          uint64             `msgpack:"id,omitempty"`
	Func        string             `msgpack:"fn,omitempty"`
	Args        msgpack.RawMessage `msgpack:"args,omitempty"`
	Result      msgpack.RawMessage `msgpack:"result,omitempty"`
	TraceParent string             `msgpack:"traceparent,omitempty"`
	TraceState  string             `msgpack:"tracestate,omitempty"`
	BudgetUS    int64              `msgpack:"budget_us,omitempty"`
	Reset       bool               `msgpack:"reset,omitempty"`
	StreamID    uint64             `msgpack:"stream_id,omitempty"`
	Error       *rpc.Error         `msgpack:"error"`
}

// Marshal encodes m as a MessagePack envelope.
// Top-level []byte arguments and results must already contain encoded
// MessagePack. Use a field of a request or result struct for binary data.
func (Serializer) Marshal(m serialization.Envelope) ([]byte, error) {
	args, err := marshalValue(m.Args)
	if err != nil {
		return nil, err
	}
	result, err := marshalValue(m.Result)
	if err != nil {
		return nil, err
	}
	return msgpack.Marshal(&wireMessage{ID: m.ID, Func: m.Func, Args: args, Result: result, TraceParent: m.TraceParent, TraceState: m.TraceState, BudgetUS: m.BudgetUS, StreamID: m.StreamID, Reset: m.Reset, Error: m.Error})
}

// Unmarshal reads a MessagePack envelope from data. It leaves arguments and
// results encoded for [Serializer.UnmarshalArgs] and [Serializer.UnmarshalResult].
func (Serializer) Unmarshal(data []byte) (serialization.Envelope, error) {
	var w wireMessage
	if err := msgpack.Unmarshal(data, &w); err != nil {
		return serialization.Envelope{}, err
	}
	m := serialization.Envelope{
		ID: w.ID, Func: w.Func, Error: w.Error, TraceParent: w.TraceParent, TraceState: w.TraceState,
		BudgetUS: w.BudgetUS, StreamID: w.StreamID, Reset: w.Reset,
	}
	if len(w.Args) > 0 {
		m.Args = w.Args
	}
	if len(w.Result) > 0 {
		m.Result = w.Result
	}
	return m, nil
}

// UnmarshalArgs decodes the request into the supplied pointer. For a batch,
// each operation retains its encoded argument until the method is known.
func (Serializer) UnmarshalArgs(msg *rpc.Message, args interface{}) error {
	if msg.Args == nil {
		return nil
	}
	if msg.Func == rpc.BatchFunction {
		if batch, ok := args.(*rpc.BatchRequest); ok {
			if encoded, ok := msg.Args.(msgpack.RawMessage); ok {
				return unmarshalBatch(encoded, batch)
			}
		}
	}
	return unmarshalRaw(msg.Args, args, false)
}

// Preserve the encoded arguments until the dispatcher has checked the
// method and selected the concrete request type. Decoding into any and
// re-encoding each item would also lose typed map keys.
func unmarshalBatch(encoded msgpack.RawMessage, batch *rpc.BatchRequest) error {
	var wire struct {
		Calls []struct {
			Method string
			Args   msgpack.RawMessage
		}
		OrderedEvents bool
	}
	if err := msgpack.Unmarshal(encoded, &wire); err != nil {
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

// UnmarshalResult decodes the reply into the supplied pointer. It returns
// an error if the envelope has no result.
func (Serializer) UnmarshalResult(msg *rpc.Message, result interface{}) error {
	if msg.Result == nil {
		return errors.New("seagull.msgpack response must set result")
	}
	if batch, ok := result.(*rpc.BatchResponse); ok {
		if raw, ok := msg.Result.(msgpack.RawMessage); ok {
			var wire struct {
				Results []struct {
					Result msgpack.RawMessage
					Error  *rpc.Error
				}
			}
			if err := msgpack.Unmarshal(raw, &wire); err != nil {
				return err
			}
			batch.Results = make([]rpc.BatchResult, len(wire.Results))
			for i, item := range wire.Results {
				batch.Results[i] = rpc.BatchResult{Result: item.Result, Error: item.Error}
			}
			return nil
		}
	}
	return unmarshalRaw(msg.Result, result, true)
}

func marshalValue(value interface{}) (msgpack.RawMessage, error) {
	switch value := value.(type) {
	case nil:
		return nil, nil
	case msgpack.RawMessage:
		return value, nil
	case []byte:
		return msgpack.RawMessage(value), nil
	default:
		encoded, err := encodeValue(value)
		return msgpack.RawMessage(encoded), err
	}
}

func unmarshalRaw(value, destination interface{}, strict bool) error {
	switch raw := value.(type) {
	case msgpack.RawMessage:
		return decodeValue(raw, destination)
	case []byte:
		return decodeValue(raw, destination)
	case interface{ NestedRPCValue() any }:
		// A nested batch value, including []byte, still needs wire encoding.
		value := raw.NestedRPCValue()
		if encoded, ok := value.(msgpack.RawMessage); ok {
			return decodeValue(encoded, destination)
		}
		encoded, err := encodeValue(value)
		if err != nil {
			return err
		}
		return decodeValue(encoded, destination)
	default:
		if strict {
			return errors.New("seagull.msgpack value has unexpected type")
		}
		return nil
	}
}

// MarshalValue encodes one value for reuse in ordered event batches.
func (Serializer) MarshalValue(v any) ([]byte, error) { return encodeValue(v) }

// RawValue marks v as a complete MessagePack value without copying it.
// The caller must keep v unchanged while it is in use.
func (Serializer) RawValue(v []byte) any { return msgpack.RawMessage(v) }
