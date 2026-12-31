package ws_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport"
	wstransport "github.com/v-grabko1999/seagull-rpc/channel/seagull/transport/ws"
)

type wsPairSignaler struct {
	send    chan []byte
	receive chan []byte
}

func (s wsPairSignaler) Exchange(ctx context.Context, data []byte) ([]byte, error) {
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

func TestWSTransportServerInitiatesClientChannel(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	mux := http.NewServeMux()
	host := httptest.NewUnstartedServer(mux)
	peerURL := "ws://" + host.Listener.Addr().String() + "/incoming"
	clientProvider := wstransport.New(wstransport.Config{ID: "ws", InboundURL: peerURL})
	mux.HandleFunc("/incoming", clientProvider.Handle())
	host.Start()
	defer host.Close()
	client, err := clientProvider.StartClient(ctx, transport.ClientOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	serverProvider := wstransport.New(wstransport.Config{ID: "ws", AllowPeerURL: func(u *url.URL) bool { return u.String() == peerURL }})
	server, err := serverProvider.StartServer(ctx, transport.ServerOptions{Accept: func(context.Context, transport.FrameConn) error { return nil }})
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	a, b := make(chan []byte, 1), make(chan []byte, 1)
	accepted := make(chan transport.FrameConn, 1)
	failed := make(chan error, 1)
	go func() {
		conn, err := client.(transport.ClientAcceptor).AcceptAdditional(ctx, wsPairSignaler{a, b})
		if err != nil {
			failed <- err
			return
		}
		accepted <- conn
	}()
	conn, err := server.(transport.ServerInitiator).Initiate(ctx, wsPairSignaler{b, a})
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	var peer transport.FrameConn
	select {
	case peer = <-accepted:
	case err := <-failed:
		t.Fatal(err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	defer peer.Close()
	if err := conn.WriteMessage(websocket.BinaryMessage, []byte("server-initiated-ws")); err != nil {
		t.Fatal(err)
	}
	_, data, err := peer.ReadMessage()
	if err != nil || string(data) != "server-initiated-ws" {
		t.Fatalf("additional WS: %q %v", data, err)
	}
}

func TestWSTransportHandlerLifecycle(t *testing.T) {
	provider := wstransport.New(wstransport.Config{ID: "ws"})
	mux := http.NewServeMux()
	mux.HandleFunc("/rpc", provider.Handle())
	mux.HandleFunc("/health", func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, "alive") })
	host := httptest.NewServer(mux)
	defer host.Close()
	url := "ws" + strings.TrimPrefix(host.URL, "http") + "/rpc"
	if c, response, err := websocket.DefaultDialer.Dial(url, nil); err == nil || response.StatusCode != 503 {
		if c != nil {
			c.Close()
		}
		t.Fatalf("upgrade before Start: response=%v error=%v", response, err)
	}
	runtime, err := provider.StartServer(context.Background(), transport.ServerOptions{
		Accept: func(ctx context.Context, c transport.FrameConn) error {
			defer c.Close()
			c.SetReadLimit(1024)
			kind, payload, err := c.ReadMessage()
			if err != nil {
				return err
			}
			return c.WriteMessage(kind, payload)
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	conn, _, err := websocket.DefaultDialer.Dial(url, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if err := conn.WriteMessage(websocket.BinaryMessage, []byte("hello")); err != nil {
		t.Fatal(err)
	}
	_, reply, err := conn.ReadMessage()
	if err != nil || string(reply) != "hello" {
		t.Fatalf("echo: %q, %v", reply, err)
	}
	if err := runtime.Close(); err != nil {
		t.Fatal(err)
	}
	if _, response, err := websocket.DefaultDialer.Dial(url, nil); err == nil || response.StatusCode != 503 {
		t.Fatalf("upgrade after Close: response=%v error=%v", response, err)
	}
	response, err := http.Get(host.URL + "/health")
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	body, _ := io.ReadAll(response.Body)
	if string(body) != "alive" {
		t.Fatalf("external route closed: %q", body)
	}
}

func TestWSTransportClientDoesNotActivateHandler(t *testing.T) {
	provider := wstransport.New(wstransport.Config{ID: "ws", URL: "ws://127.0.0.1:1/rpc"})
	runtime, err := provider.StartClient(context.Background(), transport.ClientOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer runtime.Close()
	recorder := httptest.NewRecorder()
	provider.Handle()(recorder, httptest.NewRequest("GET", "/rpc", nil))
	if recorder.Code != 503 {
		t.Fatalf("client activated server: %d", recorder.Code)
	}
}

func TestWSTransportRejectsRemotePlaintext(t *testing.T) {
	provider := wstransport.New(wstransport.Config{ID: "ws", URL: "ws://example.com/rpc"})
	if runtime, err := provider.StartClient(context.Background(), transport.ClientOptions{}); err == nil {
		runtime.Close()
		t.Fatal("remote plaintext accepted")
	}
}

func TestWSTransportDetectsUnresponsivePeer(t *testing.T) {
	x := wstransport.New(wstransport.Config{IdleTimeout: 50 * time.Millisecond, PingPeriod: 10 * time.Millisecond})
	host := httptest.NewServer(x.Handle())
	defer host.Close()
	done := make(chan error, 1)
	runtime, err := x.StartServer(context.Background(), transport.ServerOptions{Accept: func(_ context.Context, c transport.FrameConn) error {
		_, _, err := c.ReadMessage()
		done <- err
		return err
	}})
	if err != nil {
		t.Fatal(err)
	}
	defer runtime.Close()
	peer, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(host.URL, "http"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("silent peer remained healthy")
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("WS loss was not detected")
	}
}

func TestWSTransportInboundReservationAndCancellation(t *testing.T) {
	mux := http.NewServeMux()
	host := httptest.NewUnstartedServer(mux)
	url := "ws://" + host.Listener.Addr().String() + "/incoming"
	x := wstransport.New(wstransport.Config{InboundURL: url})
	mux.HandleFunc("/incoming", x.Handle())
	host.Start()
	defer host.Close()
	runtime, err := x.StartClient(context.Background(), transport.ClientOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer runtime.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	signal := wsPairSignaler{send: make(chan []byte, 1), receive: make(chan []byte)}
	done := make(chan error, 1)
	go func() {
		conn, err := runtime.(transport.ClientAcceptor).AcceptAdditional(ctx, signal)
		if conn != nil {
			conn.Close()
		}
		done <- err
	}()
	<-signal.send
	first, _, err := websocket.DefaultDialer.Dial(url, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	second, response, err := websocket.DefaultDialer.Dial(url, nil)
	if err == nil {
		second.Close()
		t.Error("two inbound WS channels reserved for one offer")
	} else if response.StatusCode != 503 {
		t.Fatal(response.StatusCode)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("negotiation cancellation blocked")
	}
	first.SetReadDeadline(time.Now().Add(200 * time.Millisecond))
	_, _, err = first.ReadMessage()
	var timeout net.Error
	if err == nil || (errors.As(err, &timeout) && timeout.Timeout()) {
		t.Fatal("canceled negotiation left accepted WS open")
	}
}

func TestWSServerOriginPolicy(t *testing.T) {
	provider := wstransport.New(wstransport.Config{CheckOrigin: func(r *http.Request) bool { return r.Header.Get("Origin") == "https://allowed.example" }})
	runtime, err := provider.StartServer(context.Background(), transport.ServerOptions{Accept: func(_ context.Context, c transport.FrameConn) error {
		defer c.Close()
		_, _, err := c.ReadMessage()
		return err
	}})
	if err != nil {
		t.Fatal(err)
	}
	defer runtime.Close()
	host := httptest.NewServer(provider.Handle())
	defer host.Close()
	endpoint := "ws" + strings.TrimPrefix(host.URL, "http")
	conn, response, err := websocket.DefaultDialer.Dial(endpoint, http.Header{"Origin": []string{"https://denied.example"}})
	if conn != nil {
		conn.Close()
	}
	if err == nil || response == nil || response.StatusCode != http.StatusForbidden {
		t.Fatalf("denied origin response=%v err=%v", response, err)
	}
	conn, _, err = websocket.DefaultDialer.Dial(endpoint, http.Header{"Origin": []string{"https://allowed.example"}})
	if err != nil {
		t.Fatal(err)
	}
	conn.Close()
}

func TestWSFrameOwnsPayload(t *testing.T) {
	provider := wstransport.New(wstransport.Config{ID: "ws"})
	host := httptest.NewServer(provider.Handle())
	defer host.Close()

	sizes := []int{0, 1, 511, 512, 1024, 1025, 1536, 32768, 13}
	received := make(chan [][]byte, 1)
	failed := make(chan error, 1)
	server, err := provider.StartServer(t.Context(), transport.ServerOptions{
		Accept: func(_ context.Context, c transport.FrameConn) error {
			defer c.Close()
			c.SetReadLimit(32768)
			var frames [][]byte
			for range sizes {
				kind, data, err := c.ReadMessage()
				if err != nil {
					failed <- err
					return err
				}
				if kind != websocket.BinaryMessage {
					failed <- errors.New("unexpected message kind")
					return nil
				}
				frames = append(frames, data)
			}
			received <- frames
			_, _, err := c.ReadMessage()
			failed <- err
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	dialer := websocket.Dialer{WriteBufferSize: 128}
	conn, _, err := dialer.Dial("ws"+strings.TrimPrefix(host.URL, "http"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	var want [][]byte
	for i, size := range sizes {
		data := bytes.Repeat([]byte{byte(i + 1)}, size)
		want = append(want, data)
		if err := conn.WriteMessage(websocket.BinaryMessage, data); err != nil {
			t.Fatal(err)
		}
	}
	select {
	case got := <-received:
		for i := range want {
			if !bytes.Equal(got[i], want[i]) {
				t.Fatalf("message %d changed after a subsequent read", i)
			}
		}
	case err := <-failed:
		t.Fatal(err)
	case <-time.After(5 * time.Second):
		t.Fatal("timed out reading messages")
	}
	// A fragmented message must still obey the limit for the entire message.
	_ = conn.WriteMessage(websocket.BinaryMessage, make([]byte, 32769))
	select {
	case err := <-failed:
		if !errors.Is(err, websocket.ErrReadLimit) {
			t.Fatalf("read error = %v, want message size limit", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("read limit did not terminate the frame")
	}
}
