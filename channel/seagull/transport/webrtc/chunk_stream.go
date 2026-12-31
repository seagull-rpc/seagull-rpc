package webrtc

import (
	"io"
	"sync"
	"time"

	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport"
)

const channelChunk = 16 << 10

// A DataChannel reads complete SCTP messages, while NewStream expects a
// byte stream. A reader owns one buffer once it starts receiving. Only
// refill it after the consumer has drained the previous message.
type chunkStream struct {
	raw     transport.DeadlineStream
	readMu  sync.Mutex
	writeMu sync.Mutex
	buf     []byte
	pending []byte
	readErr error
}

func (s *chunkStream) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	s.readMu.Lock()
	defer s.readMu.Unlock()
	if s.buf == nil {
		s.buf = make([]byte, channelChunk)
	}
	for len(s.pending) == 0 {
		if s.readErr != nil {
			err := s.readErr
			s.readErr = nil
			return 0, err
		}
		n, err := s.raw.Read(s.buf)
		s.pending = s.buf[:n]
		// Deliver any final bytes before reporting the read error.
		s.readErr = err
	}
	n := copy(p, s.pending)
	s.pending = s.pending[n:]
	return n, nil
}

func (s *chunkStream) Write(p []byte) (int, error) {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	total := 0
	for len(p) != 0 {
		part := p
		if len(part) > channelChunk {
			part = part[:channelChunk]
		}
		n, err := s.raw.Write(part)
		total += n
		if err != nil {
			return total, err
		}
		if n != len(part) {
			return total, io.ErrShortWrite
		}
		p = p[n:]
	}
	return total, nil
}

func (s *chunkStream) SetReadDeadline(t time.Time) error  { return s.raw.SetReadDeadline(t) }
func (s *chunkStream) SetWriteDeadline(t time.Time) error { return s.raw.SetWriteDeadline(t) }
func (s *chunkStream) Close() error                       { return s.raw.Close() }
