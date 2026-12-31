package ws

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gorilla/websocket"

	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport"
)

func TestBrowserSubprotocolHandshakeDoesNotEchoBearer(t *testing.T) {
	provider := New(Config{})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	runtime, err := provider.StartServer(ctx, transport.ServerOptions{
		Accept: func(_ context.Context, conn transport.FrameConn) error {
			// Read until the test peer closes so the HTTP handler exits.
			_, _, err := conn.ReadMessage()
			return err
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer runtime.Close()

	server := httptest.NewServer(provider.Handle())
	defer server.Close()
	endpoint := "ws" + strings.TrimPrefix(server.URL, "http")

	// A bearer is offered in request headers but never selected as a
	// subprotocol (or reflected by the server). Chrome requires an agreed
	// protocol when the client sends a nonempty protocol offer.
	bearer := "rstsss.sample-secret-never-echo"
	browser := websocket.Dialer{Subprotocols: []string{"seagull", bearer}}
	conn, response, err := browser.Dial(endpoint, http.Header{"Origin": []string{server.URL}})
	if err != nil {
		t.Fatalf("browser handshake: %v", err)
	}
	if conn.Subprotocol() != "seagull" || response.Header.Get("Sec-WebSocket-Protocol") != "seagull" {
		t.Fatalf("negotiated protocol=%q, response header=%q; want seagull", conn.Subprotocol(), response.Header.Get("Sec-WebSocket-Protocol"))
	}
	if strings.Contains(response.Header.Get("Sec-WebSocket-Protocol"), bearer) {
		t.Fatal("server echoed a bearer token in the response")
	}
	conn.Close()

	// Existing Go clients do not offer any protocol and must still upgrade.
	native := websocket.Dialer{}
	conn, response, err = native.Dial(endpoint, nil)
	if err != nil {
		t.Fatalf("legacy Go websocket handshake: %v", err)
	}
	defer conn.Close()
	if conn.Subprotocol() != "" || response.Header.Get("Sec-WebSocket-Protocol") != "" {
		t.Fatalf("legacy protocol unexpectedly changed: %q", conn.Subprotocol())
	}
}
