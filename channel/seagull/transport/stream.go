package transport

import (
	"encoding/binary"
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"time"
)

// Fit the header and the first payload bytes in one DataChannel message.
// QUIC also benefits from one stream write for a small frame. Keep scratch
// space only for the duration of that write, never for the entire payload.
const frameBlockSize = 16 << 10
const frameHeaderSize = 5

var frameBlocks = sync.Pool{New: func() any { return new([frameBlockSize]byte) }}

// DeadlineStream supports bounded I/O. Close interrupts both directions, including a
// blocked Read.
type DeadlineStream interface {
	io.ReadWriteCloser
	SetReadDeadline(time.Time) error
	SetWriteDeadline(time.Time) error
}

// NewStream frames a reliable stream. Each frame starts with a four-byte big-endian
// payload length followed by a one-byte TextMessage or BinaryMessage type and the
// payload. The length excludes the header. The owner closes the connection.
func NewStream(stream DeadlineStream, owner func() error) FrameConn {
	frame := &streamFrame{stream: stream, owner: owner}
	frame.limit.Store(16 << 10)
	return frame
}

type streamFrame struct {
	stream    DeadlineStream
	owner     func() error
	limit     atomic.Int64
	writeMu   sync.Mutex
	closeOnce sync.Once
	closeErr  error
}

func (f *streamFrame) SetReadLimit(n int64)               { f.limit.Store(n) }
func (f *streamFrame) SetReadDeadline(t time.Time) error  { return f.stream.SetReadDeadline(t) }
func (f *streamFrame) SetWriteDeadline(t time.Time) error { return f.stream.SetWriteDeadline(t) }

func (f *streamFrame) ReadMessage() (int, []byte, error) {
	var header [frameHeaderSize]byte
	if _, err := io.ReadFull(f.stream, header[:]); err != nil {
		return 0, nil, err
	}
	size := int64(binary.BigEndian.Uint32(header[:4]))
	if size <= 0 || size > f.limit.Load() {
		return 0, nil, errors.New("stream frame exceeds the limit")
	}
	if header[4] != TextMessage && header[4] != BinaryMessage {
		return 0, nil, errors.New("unknown stream frame type")
	}
	payload := make([]byte, int(size))
	_, err := io.ReadFull(f.stream, payload)
	return int(header[4]), payload, err
}

func (f *streamFrame) WriteMessage(kind int, payload []byte) error {
	if len(payload) == 0 || uint64(len(payload)) > uint64(^uint32(0)) || (kind != TextMessage && kind != BinaryMessage) {
		return errors.New("invalid stream frame")
	}
	f.writeMu.Lock()
	defer f.writeMu.Unlock()
	block := frameBlocks.Get().(*[frameBlockSize]byte)
	binary.BigEndian.PutUint32(block[:4], uint32(len(payload)))
	block[4] = byte(kind)
	first := copy(block[frameHeaderSize:], payload)
	size := frameHeaderSize + first
	err := f.writeAll(block[:size:size])
	clear(block[:size])
	frameBlocks.Put(block)
	if err != nil {
		return err
	}
	return f.writeAll(payload[first:])
}

func (f *streamFrame) writeAll(data []byte) error {
	for len(data) > 0 {
		n, err := f.stream.Write(data)
		if err != nil {
			return err
		}
		if n <= 0 || n > len(data) {
			return io.ErrShortWrite
		}
		data = data[n:]
	}
	return nil
}

func (f *streamFrame) Close() error {
	f.closeOnce.Do(func() {
		f.closeErr = f.stream.Close()
		if f.owner != nil {
			f.closeErr = errors.Join(f.closeErr, f.owner())
		}
	})
	return f.closeErr
}
