package quic

import (
	"context"
	"testing"
	"time"

	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport"
)

type pipeSignaler struct {
	send    chan []byte
	receive chan []byte
}

func (s pipeSignaler) Exchange(ctx context.Context, data []byte) ([]byte, error) {
	select {
	case s.send <- data:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	select {
	case data := <-s.receive:
		return data, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func TestQUICProviderICEUsesServerDialAndClientAccept(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	config := Config{ID: "ice", Mode: ICE, BindIP: "127.0.0.1", IncludeLoopback: true}
	serverProvider, clientProvider := New(config), New(config)
	server, err := serverProvider.StartServer(ctx, transport.ServerOptions{Accept: func(context.Context, transport.FrameConn) error { t.Error("unexpected bootstrap"); return nil }})
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	client, err := clientProvider.StartClient(ctx, transport.ClientOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	a, b := make(chan []byte, 1), make(chan []byte, 1)
	result := make(chan transport.FrameConn, 1)
	failure := make(chan error, 1)
	go func() {
		conn, err := client.(transport.ClientAcceptor).AcceptAdditional(ctx, pipeSignaler{a, b})
		if err != nil {
			failure <- err
			return
		}
		result <- conn
	}()
	serverConn, err := server.(transport.ServerInitiator).Initiate(ctx, pipeSignaler{b, a})
	if err != nil {
		t.Fatal(err)
	}
	defer serverConn.Close()
	var clientConn transport.FrameConn
	select {
	case clientConn = <-result:
	case err := <-failure:
		t.Fatal(err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	defer clientConn.Close()
	done := make(chan error, 1)
	go func() { done <- serverConn.WriteMessage(2, []byte("server-dial")) }()
	kind, payload, err := clientConn.ReadMessage()
	if err != nil || kind != 2 || string(payload) != "server-dial" {
		t.Fatalf("ICE delivery: %d %q %v", kind, payload, err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if _, ok := serverConn.(transport.StreamMux); !ok {
		t.Fatal("QUIC has no independent upload streams")
	}
	serverMux := serverConn.(transport.BoundStreamMux)
	clientMux, ok := clientConn.(transport.BoundStreamMux)
	if !ok {
		t.Fatal("client does not support bound streams")
	}
	streamCtx, stop := context.WithCancel(ctx)
	defer stop()
	finished := make(chan struct{})
	seen := make(chan string, 2)
	go func() {
		defer close(finished)
		serverMux.ServeStreams(streamCtx, func(frame transport.FrameConn, preface []byte) {
			kind, data, err := frame.ReadMessage()
			if err != nil || kind != transport.BinaryMessage {
				seen <- "bad frame"
				return
			}
			seen <- string(preface) + ":" + string(data)
		})
	}()
	for _, tc := range []struct {
		preface []byte
		want    string
	}{{nil, ":payload"}, {[]byte("opaque"), "opaque:payload"}} {
		var f transport.FrameConn
		var err error
		if tc.preface == nil {
			f, err = clientMux.OpenStream(ctx)
		} else {
			f, err = clientMux.OpenBoundStream(ctx, tc.preface)
		}
		if err != nil {
			t.Fatal(err)
		}
		if err = f.WriteMessage(transport.BinaryMessage, []byte("payload")); err != nil {
			t.Fatal(err)
		}
		select {
		case got := <-seen:
			if got != tc.want {
				t.Fatalf("received %q want %q", got, tc.want)
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		_ = f.SetReadDeadline(time.Now().Add(time.Second))
		if _, _, err = f.ReadMessage(); err == nil {
			t.Fatal("handler did not close stream")
		}
		f.Close()
	}
	for _, invalid := range [][]byte{nil, []byte(streamMarker), make([]byte, maxStreamPreface+1)} {
		if _, err := clientMux.OpenBoundStream(ctx, invalid); err == nil {
			t.Fatal("accepted invalid preface")
		}
	}
	stop()
	select {
	case <-finished:
	case <-ctx.Done():
		t.Fatal("accept loop did not stop")
	}

}
