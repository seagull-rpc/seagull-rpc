// Package serialization defines the message format used by an RPC channel.
package serialization

import "github.com/v-grabko1999/seagull-rpc/rpc"

// Envelope contains the fields an RPC channel can send or receive.
// The active Serializer determines their representation on the wire.
type Envelope struct {
	ID          uint64
	Func        string
	Args        any
	Result      any
	Error       *rpc.Error
	TraceParent string
	TraceState  string
	BudgetUS    int64
	StreamID    uint64
	Reset       bool
}

// EnvelopeFromMessage copies the wire fields of m into an Envelope.
// Args, Result and Error still refer to the same underlying values.
func EnvelopeFromMessage(m *rpc.Message) Envelope {
	return Envelope{
		ID: m.ID, Func: m.Func, Args: m.Args, Result: m.Result, Error: m.Error,
		TraceParent: m.TraceParent, TraceState: m.TraceState, BudgetUS: m.BudgetUS,
		StreamID: m.StreamID, Reset: m.Reset,
	}
}

// ApplyTo replaces the wire fields of m and preserves its local metadata.
func (e Envelope) ApplyTo(m *rpc.Message) {
	m.ID = e.ID
	m.Func = e.Func
	m.Args = e.Args
	m.Result = e.Result
	m.Error = e.Error
	m.TraceParent = e.TraceParent
	m.TraceState = e.TraceState
	m.BudgetUS = e.BudgetUS
	m.StreamID = e.StreamID
	m.Reset = e.Reset
}

// Serializer converts envelopes and decodes their values. Implementations must
// be safe for concurrent use. ID must uniquely identify a stable, interoperable
// format, including any encoding configuration.
type Serializer interface {
	rpc.ValueDecoder
	ID() string

	// Marshal encodes one envelope. The channel may share the encoded
	// bytes across recipients using the same format.
	Marshal(Envelope) ([]byte, error)

	// Unmarshal decodes the envelope. Args and Result may retain their
	// encoded representation until the [rpc.ValueDecoder] methods run.
	Unmarshal([]byte) (Envelope, error)
}
