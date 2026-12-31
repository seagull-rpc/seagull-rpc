package webrtc

import (
	"bytes"
	"io"
	"reflect"
	"testing"
	"time"

	pion "github.com/pion/webrtc/v4"
)

type recordingChannel struct {
	pending []byte
	chunks  [][]byte
	closed  bool
}

func (c *recordingChannel) Read(buf []byte) (int, error) {
	if len(c.pending) == 0 {
		return 0, io.EOF
	}
	n := copy(buf, c.pending)
	c.pending = c.pending[n:]
	return n, nil
}
func (c *recordingChannel) Write(buf []byte) (int, error) {
	c.chunks = append(c.chunks, append([]byte(nil), buf...))
	return len(buf), nil
}
func (c *recordingChannel) Close() error                     { c.closed = true; return nil }
func (c *recordingChannel) SetReadDeadline(time.Time) error  { return nil }
func (c *recordingChannel) SetWriteDeadline(time.Time) error { return nil }

func TestChunkStreamSplitsMessagesAndPreservesBytes(t *testing.T) {
	data := bytes.Repeat([]byte{0, 1, 2, 3, 4}, 13000)
	wire := &recordingChannel{}
	stream := &chunkStream{raw: wire}
	written, err := stream.Write(data)
	if err != nil || written != len(data) {
		t.Fatalf("write = %d, %v", written, err)
	}
	if len(wire.chunks) != 4 {
		t.Fatalf("chunks = %d", len(wire.chunks))
	}
	var combined []byte
	for _, part := range wire.chunks {
		if len(part) > channelChunk {
			t.Fatalf("oversized SCTP message %d", len(part))
		}
		combined = append(combined, part...)
	}
	if !bytes.Equal(combined, data) {
		t.Fatal("chunked write lost bytes")
	}
	// Even when the consumer reads only five-byte frame headers, leftover
	// bytes of the same SCTP message must remain available.
	wire.pending = combined
	var decoded []byte
	for {
		buffer := make([]byte, 5)
		n, e := stream.Read(buffer)
		decoded = append(decoded, buffer[:n]...)
		if e == io.EOF {
			break
		}
		if e != nil {
			t.Fatal(e)
		}
	}
	if !bytes.Equal(decoded, data) {
		t.Fatal("chunked read lost bytes")
	}
	if err := stream.Close(); err != nil || !wire.closed {
		t.Fatalf("close: %v", err)
	}
}

func TestProviderDefaultAndCustomICEServers(t *testing.T) {
	want := []pion.ICEServer{{URLs: []string{"stun:stun.cloudflare.com:3478", "stun:stun.l.google.com:19302"}}}
	for _, servers := range [][]pion.ICEServer{nil, {}} {
		configured := New(Config{ICEServers: servers})
		if !reflect.DeepEqual(configured.config.ICEServers, want) {
			t.Fatalf("default ICE servers: %v", configured.config.ICEServers)
		}
		configured.config.ICEServers[0].URLs[0] = "stun:changed.example:3478"
		if !reflect.DeepEqual(New(Config{}).config.ICEServers, want) {
			t.Fatal("defaults share mutable URLs")
		}
	}
	custom := []pion.ICEServer{{URLs: []string{"turn:relay.example:3478"}, Username: "user", Credential: "test-credential"}}
	if !reflect.DeepEqual(New(Config{ICEServers: custom}).config.ICEServers, custom) {
		t.Fatal("custom ICE/TURN configuration changed")
	}
}
