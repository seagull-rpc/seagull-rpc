package transport

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"sync"
	"testing"
	"time"
)

type frameStreamStub struct {
	bytes.Buffer
	write func([]byte) (int, error)
}

func (s *frameStreamStub) Write(p []byte) (int, error)    { return s.write(p) }
func (*frameStreamStub) Close() error                     { return nil }
func (*frameStreamStub) SetReadDeadline(time.Time) error  { return nil }
func (*frameStreamStub) SetWriteDeadline(time.Time) error { return nil }

func TestStreamShortWritesPreserveFrames(t *testing.T) {
	s := new(frameStreamStub)
	s.write = func(p []byte) (int, error) { return s.Buffer.Write(p[:min(len(p), 11)]) }
	f := NewStream(s, nil)
	f.SetReadLimit(2 * frameBlockSize)
	payloads := [][]byte{[]byte("hello"), bytes.Repeat([]byte{4, 5}, frameBlockSize), {3}}
	for i, data := range payloads {
		if err := f.WriteMessage(1+i%2, data); err != nil {
			t.Fatal(err)
		}
	}
	for i, data := range payloads {
		kind, got, err := f.ReadMessage()
		if err != nil || kind != 1+i%2 || !bytes.Equal(got, data) {
			t.Fatalf("frame %d, type %d, length %d, err %v", i, kind, len(got), err)
		}
	}
	if s.Len() != 0 {
		t.Fatal("unexpected trailing bytes")
	}
}

func TestStreamWriteFailure(t *testing.T) {
	for _, tc := range []struct {
		name      string
		failAt    int
		n         int
		err, want error
	}{
		{"zero progress", 1, 0, nil, io.ErrShortWrite},
		{"partial error", 1, 1, io.ErrClosedPipe, io.ErrClosedPipe},
		{"tail error", 2, 0, io.ErrClosedPipe, io.ErrClosedPipe},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := new(frameStreamStub)
			writes := 0
			s.write = func(p []byte) (int, error) {
				writes++
				if writes == tc.failAt {
					return tc.n, tc.err
				}
				return len(p), nil
			}
			f := NewStream(s, nil)
			if err := f.WriteMessage(2, make([]byte, 2*frameBlockSize)); !errors.Is(err, tc.want) || writes != tc.failAt {
				t.Fatalf("writes = %d, err = %v", writes, err)
			}
		})
	}
}

func TestStreamConcurrentFrames(t *testing.T) {
	s := new(frameStreamStub)
	s.write = s.Buffer.Write
	f := NewStream(s, nil)
	const total = 16
	var wg sync.WaitGroup
	for i := range total {
		wg.Go(func() {
			data := bytes.Repeat([]byte{byte(i)}, frameBlockSize+i)
			if err := f.WriteMessage(2, data); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	f.SetReadLimit(frameBlockSize + total)
	seen := make(map[byte]bool)
	for range total {
		_, p, err := f.ReadMessage()
		if err != nil || len(p) == 0 {
			t.Fatalf("read: %v", err)
		}
		id := p[0]
		if id >= total || seen[id] || !bytes.Equal(p, bytes.Repeat([]byte{id}, frameBlockSize+int(id))) {
			t.Fatalf("interleaved or repeated frame %d", id)
		}
		seen[id] = true
	}
}

func TestStreamRejectsInvalidFrames(t *testing.T) {
	s := new(frameStreamStub)
	s.write = func(p []byte) (int, error) { t.Fatal("invalid frame reached stream"); return 0, nil }
	f := NewStream(s, nil)
	if f.WriteMessage(0, []byte{1}) == nil || f.WriteMessage(2, nil) == nil {
		t.Fatal("invalid frame accepted")
	}
	f.SetReadLimit(8)
	for _, h := range [][5]byte{{0, 0, 0, 0, 1}, {0, 0, 0, 9, 2}, {0, 0, 0, 1, 3}} {
		s.Buffer.Write(h[:])
		if _, _, err := f.ReadMessage(); err == nil || errors.Is(err, io.EOF) {
			t.Fatalf("header %v, length %d: %v", h, binary.BigEndian.Uint32(h[:4]), err)
		}
	}
}
