package seagull_test

import (
	"crypto/ed25519"
	"crypto/rand"
	"net/http"
	"strings"
	"testing"

	"github.com/gorilla/websocket"

	"github.com/v-grabko1999/seagull-rpc/channel/seagull"
	rpcserver "github.com/v-grabko1999/seagull-rpc/server"
)

func TestSeagullAcceptsAnyOrigin(t *testing.T) {
	_, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	_, srv := startIntegrationServer(t, seagull.ServerConfig{SignPriv: priv, KeyID: "origin-test"}, rpcserver.Config{})
	defer srv.Close()
	for _, test := range []struct {
		name      string
		origin    []string
		forwarded bool
	}{
		{name: "native"},
		{name: "same-origin", origin: []string{srv.URL}},
		{name: "foreign", origin: []string{"https://foreign.example"}},
		{name: "wrong-scheme", origin: []string{strings.Replace(srv.URL, "http://", "https://", 1)}},
		{name: "wrong-port", origin: []string{"http://127.0.0.1:1"}},
		{name: "null", origin: []string{"null"}},
		{name: "empty", origin: []string{""}},
		{name: "duplicates", origin: []string{srv.URL, srv.URL}},
		{name: "userinfo", origin: []string{strings.Replace(srv.URL, "http://", "http://fixture@", 1)}},
		{name: "path", origin: []string{srv.URL + "/"}},
		{name: "query", origin: []string{srv.URL + "?"}},
		{name: "fragment", origin: []string{srv.URL + "#"}},
		{name: "spoofed-proxy", origin: []string{strings.Replace(srv.URL, "http://", "https://", 1)}, forwarded: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			headers := http.Header{}
			if test.origin != nil {
				headers["Origin"] = test.origin
			}
			if test.forwarded {
				headers.Set("X-Forwarded-Proto", "https")
				headers.Set("X-Forwarded-Host", "foreign.example")
				headers.Set("Forwarded", "proto=https;host=foreign.example")
			}
			conn, resp, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(srv.URL, "http")+"/rpc-seagull", headers)
			if conn != nil {
				conn.Close()
			}
			if err != nil || resp == nil || resp.StatusCode != http.StatusSwitchingProtocols {
				t.Fatalf("WebSocket upgrade rejected by origin policy: status=%v error=%v", resp, err)
			}
		})
	}
}
