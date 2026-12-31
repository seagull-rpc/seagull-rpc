// Package packet composes serialization, compression and broadcast framing.
package packet

import (
	"encoding/binary"
	"errors"
	"strings"

	"github.com/v-grabko1999/seagull-rpc/internal/limits"
	"github.com/v-grabko1999/seagull-rpc/rpc"
	"github.com/v-grabko1999/seagull-rpc/serialization"
)

type Compression interface {
	ID() string
	Enabled() bool
	Hash() string
	Attempts(int) bool
	Compress([]byte) ([]byte, error)
	DecompressLimit([]byte, int) ([]byte, error)
}

const prefixSize = 21
const traceLimit = 512

var errBroadcast = errors.New("invalid broadcast frame")

type valueMarshaler interface {
	MarshalValue(any) ([]byte, error)
	RawValue([]byte) any
}

func broadcastArgs(m *rpc.Message, f serialization.Serializer) (any, error) {
	encoder, ok := f.(valueMarshaler)
	if !ok {
		return m.Args, nil
	}
	items := m.Broadcast.Items
	if len(items) == 1 {
		b, _, err := items[0].Format(f.ID()).Get(func() ([]byte, error) {
			start := m.Timing.Start()
			b, e := encoder.MarshalValue(m.Args)
			m.Timing.End("broadcast.item", start, 0, len(b))
			return b, e
		})
		if err != nil {
			return nil, err
		}
		return encoder.RawValue(b), nil
	}
	batch, ok := m.Args.(rpc.BatchRequest)
	if !ok || !batch.OrderedEvents || m.Func != rpc.BatchFunction || len(batch.Calls) != len(items) || len(items) == 0 {
		return nil, errBroadcast
	}
	calls := make([]rpc.BatchOperation, len(items))
	size := 0
	for i, op := range batch.Calls {
		b, _, err := items[i].Format(f.ID()).Get(func() ([]byte, error) {
			start := m.Timing.Start()
			b, e := encoder.MarshalValue(op.Args)
			m.Timing.End("broadcast.item", start, 0, len(b))
			return b, e
		})
		if err != nil {
			return nil, err
		}
		size += len(b)
		if size > limits.Message {
			return nil, errBroadcast
		}
		calls[i] = rpc.BatchOperation{Method: op.Method, Args: encoder.RawValue(b)}
	}
	return rpc.BatchRequest{Calls: calls, OrderedEvents: true}, nil
}

func compress(m *rpc.Message, c Compression, b []byte) ([]byte, error) {
	start := m.Timing.Start()
	out, err := c.Compress(b)
	name := "compress.pass"
	if len(out) > 0 && out[0] != 0 {
		name = "compress"
	} else if !c.Enabled() {
		name = "compress.off"
	} else if c.Attempts(len(b)) {
		name = "compress.fallback"
	}
	m.Timing.End(name, start, len(b), len(out))
	return out, err
}
func MarshalParts(m *rpc.Message, f serialization.Serializer, c Compression) ([]byte, []byte, error) {
	if m.Broadcast == nil {
		start := m.Timing.Start()
		b, e := f.Marshal(serialization.EnvelopeFromMessage(m))
		m.Timing.End("encode", start, 0, len(b))
		if e != nil {
			return nil, nil, e
		}
		b, e = compress(m, c, b)
		return nil, b, e
	}
	if m.ID == 0 || m.Func == "" || m.Error != nil || m.Result != nil || m.StreamID != 0 || m.Reset || len(m.TraceParent) > traceLimit || len(m.TraceState) > traceLimit {
		return nil, nil, errBroadcast
	}
	n := prefixSize + len(m.TraceParent) + len(m.TraceState)
	plain, _, err := m.Broadcast.Format(f.ID()).Get(func() ([]byte, error) {
		start := m.Timing.Start()
		v := serialization.EnvelopeFromMessage(m)
		args, err := broadcastArgs(m, f)
		if err != nil {
			return nil, err
		}
		v.Args = args
		v.ID = 0
		v.BudgetUS = 0
		v.TraceParent = ""
		v.TraceState = ""
		b, e := f.Marshal(v)
		m.Timing.End("encode", start, 0, len(b))
		return b, e
	})
	if err != nil {
		return nil, nil, err
	}
	if len(plain) > limits.Message-n {
		return nil, nil, errBroadcast
	}
	start := m.Timing.Start()
	frame, hit, err := m.Broadcast.EncodedVariant(f.ID(), c.ID(), c.Hash()).Get(func() ([]byte, error) { return compress(m, c, plain) })
	if err != nil {
		return nil, nil, err
	}
	if hit {
		m.Timing.End("broadcast.reuse", start, len(plain), len(frame))
	}
	start = m.Timing.Start()
	p := make([]byte, n)
	p[0] = 2
	binary.BigEndian.PutUint64(p[1:], m.ID)
	binary.BigEndian.PutUint64(p[9:], uint64(m.BudgetUS))
	binary.BigEndian.PutUint16(p[17:], uint16(len(m.TraceParent)))
	binary.BigEndian.PutUint16(p[19:], uint16(len(m.TraceState)))
	copy(p[21:], m.TraceParent)
	copy(p[21+len(m.TraceParent):], m.TraceState)
	m.Timing.End("broadcast.header", start, 0, len(p))
	return p, frame, nil
}
func Unmarshal(data []byte, m *rpc.Message, limit int, f serialization.Serializer, c Compression) error {
	start := m.Timing.Start()
	var header []byte
	if len(data) > 0 && data[0] == 2 {
		if len(data) <= prefixSize || len(data) > limit+1 || binary.BigEndian.Uint64(data[1:]) == 0 {
			return errBroadcast
		}
		a, b := int(binary.BigEndian.Uint16(data[17:])), int(binary.BigEndian.Uint16(data[19:]))
		n := prefixSize + a + b
		if a > traceLimit || b > traceLimit || n >= len(data) {
			return errBroadcast
		}
		header, data = data[:n], data[n:]
	}
	size := len(data)
	compressed := size > 0 && data[0] != 0
	plain, err := c.DecompressLimit(data, limit)
	if err != nil {
		return err
	}
	if len(plain) > limit-len(header) {
		return errBroadcast
	}
	name := "decompress.pass"
	if !c.Enabled() {
		name = "decompress.off"
	}
	if compressed {
		name = "decompress"
	}
	m.Timing.End(name, start, size, len(plain))
	start = m.Timing.Start()
	decoded, err := f.Unmarshal(plain)
	if err != nil {
		return err
	}
	m.Timing.End("decode", start, len(plain), 0)
	if header != nil {
		if decoded.Reset || decoded.ID != 0 || decoded.StreamID != 0 || decoded.BudgetUS != 0 || decoded.TraceParent != "" || decoded.TraceState != "" || decoded.Func == "" || strings.HasPrefix(decoded.Func, "_seagull.") || decoded.Error != nil || decoded.Result != nil {
			return errBroadcast
		}
		decoded.ID = binary.BigEndian.Uint64(header[1:])
		decoded.BudgetUS = int64(binary.BigEndian.Uint64(header[9:]))
		split := prefixSize + int(binary.BigEndian.Uint16(header[17:]))
		decoded.TraceParent = string(header[prefixSize:split])
		decoded.TraceState = string(header[split:])
	}
	m.Broadcast = nil
	decoded.ApplyTo(m)
	return nil
}
