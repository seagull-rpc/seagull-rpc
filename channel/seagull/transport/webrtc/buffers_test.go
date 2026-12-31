package webrtc

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport"
)

func TestServeStreamsClosesCallbackAndStops(t *testing.T) {
	b := &buffers{stop: make(chan struct{}), pending: make(chan transport.FrameConn, 1)}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	seen := make(chan bool, 1)
	go func() {
		defer close(done)
		b.ServeStreams(ctx, func(frame transport.FrameConn, header []byte) { seen <- header == nil })
	}()
	a, other := net.Pipe()
	defer other.Close()
	b.pending <- transport.NewStream(a, nil)
	select {
	case valid := <-seen:
		if !valid {
			t.Fatal("unexpected header")
		}
	case <-time.After(time.Second):
		t.Fatal("callback missing")
	}
	_ = other.SetReadDeadline(time.Now().Add(time.Second))
	buf := make([]byte, 1)
	if _, err := other.Read(buf); err == nil {
		t.Fatal("callback did not close stream")
	}
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("accept loop did not stop")
	}
}
