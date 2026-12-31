package webrtc

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport"
)

// Each Read returns at most one complete DataChannel message. Keep the
// payload and the sinks out of the allocation measurements.
type loopChannel struct {
	data          []byte
	reads, writes int
	readErr       error
}

func (c *loopChannel) Read(p []byte) (int, error) {
	c.reads++
	if len(c.data) > len(p) {
		return 0, io.ErrShortBuffer
	}
	return copy(p, c.data), c.readErr
}
func (c *loopChannel) Write(p []byte) (int, error) {
	c.writes++
	return len(p), nil
}
func (*loopChannel) Close() error                     { return nil }
func (*loopChannel) SetReadDeadline(time.Time) error  { return nil }
func (*loopChannel) SetWriteDeadline(time.Time) error { return nil }

func BenchmarkChunkStreamRead(b *testing.B) {
	c := &loopChannel{data: make([]byte, 192)}
	s := &chunkStream{raw: c}
	var header [5]byte
	var body [187]byte
	b.ReportAllocs()
	for b.Loop() {
		if _, err := io.ReadFull(s, header[:]); err != nil {
			b.Fatal(err)
		}
		if _, err := io.ReadFull(s, body[:]); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkDataChannelWriteFrame(b *testing.B) {
	c := &loopChannel{}
	f := transport.NewStream(&chunkStream{raw: c}, nil)
	data := make([]byte, 187)
	b.ReportAllocs()
	for b.Loop() {
		if err := f.WriteMessage(2, data); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportMetric(float64(c.writes)/float64(b.N), "messages/op")
}

func TestChunkStreamPendingAndFinalError(t *testing.T) {
	// A detached channel may return data together with an error.
	raw := &loopChannel{data: []byte("header+body"), readErr: io.EOF}
	s := &chunkStream{raw: raw}
	if n, err := s.Read(nil); n != 0 || err != nil || raw.reads != 0 {
		t.Fatalf("empty read %d %v, raw reads %d", n, err, raw.reads)
	}
	var p [3]byte
	var got []byte
	for i := 0; i < 6; i++ {
		n, err := s.Read(p[:])
		got = append(got, p[:n]...)
		if errors.Is(err, io.EOF) {
			if !bytes.Equal(got, raw.data) || raw.reads != 1 {
				t.Fatalf("got %q, raw reads %d", got, raw.reads)
			}
			return
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	t.Fatal("lost final error")
}

func TestChunkStreamSteadyReadReusesStorage(t *testing.T) {
	raw := &loopChannel{data: []byte("small")}
	s := &chunkStream{raw: raw}
	var buf [5]byte
	allocs := testing.AllocsPerRun(100, func() {
		if n, err := s.Read(buf[:]); n != len(buf) || err != nil || !bytes.Equal(buf[:], raw.data) {
			t.Fatalf("read %q, %d, %v", buf, n, err)
		}
	})
	if allocs != 0 {
		t.Fatalf("steady read allocated %.1f times per message", allocs)
	}
}

// Keep the byte format used by both the Go peer and RTCFrames in TypeScript.
func TestDataChannelFrameBoundaries(t *testing.T) {
	for _, size := range []int{1, channelChunk - 5, channelChunk - 4, channelChunk, 2*channelChunk - 5, 3*channelChunk + 1} {
		c := &recordingChannel{}
		f := transport.NewStream(&chunkStream{raw: c}, nil)
		data := bytes.Repeat([]byte{byte(size)}, size)
		if err := f.WriteMessage(2, data); err != nil {
			t.Fatal(err)
		}
		if len(c.chunks) != (5+size+channelChunk-1)/channelChunk {
			t.Fatalf("payload %d, chunks %d", size, len(c.chunks))
		}
		for i, chunk := range c.chunks {
			if len(chunk) == 0 || len(chunk) > channelChunk {
				t.Fatalf("chunk %d, length %d", i, len(chunk))
			}
		}
		wire := bytes.Join(c.chunks, nil)
		if len(wire) != 5+size || binary.BigEndian.Uint32(wire[:4]) != uint32(size) || wire[4] != 2 || !bytes.Equal(data, wire[5:]) {
			t.Fatalf("invalid frame of %d bytes", size)
		}
	}
}

type fragmentedChannel struct {
	recordingChannel
	packets [][]byte
}

func (s *fragmentedChannel) Read(p []byte) (int, error) {
	if len(s.packets) == 0 {
		return 0, io.EOF
	}
	packet := s.packets[0]
	s.packets = s.packets[1:]
	if len(p) < len(packet) {
		return 0, io.ErrShortBuffer
	}
	return copy(p, packet), nil
}

func TestDataChannelFragmentedAndPackedFrames(t *testing.T) {
	c := &fragmentedChannel{packets: [][]byte{
		{0, 0, 0, 3, 1}, []byte("abc"), // Separate header and body.
		{}, {0, 0}, {0, 2, 2, 4}, {5, 0, 0, 0, 1, 2, 6}, // Partial header and payload, then another frame.
	}}
	f := transport.NewStream(&chunkStream{raw: c}, nil)
	var first []byte
	for i, want := range [][]byte{[]byte("abc"), {4, 5}, {6}} {
		kind, got, err := f.ReadMessage()
		if err != nil || kind != min(1+i, 2) || !bytes.Equal(got, want) {
			t.Fatalf("frame %d, kind %d, data %v, err %v", i, kind, got, err)
		}
		if i == 0 {
			first = got
		}
	}
	if string(first) != "abc" {
		t.Fatal("refilling buffer corrupted a previously delivered frame")
	}
	if _, _, err := f.ReadMessage(); !errors.Is(err, io.EOF) {
		t.Fatalf("final read: %v", err)
	}
}
