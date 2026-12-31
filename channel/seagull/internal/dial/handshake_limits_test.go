package dial

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"github.com/v-grabko1999/seagull-rpc/channel/seagull/rotation"
	"github.com/v-grabko1999/seagull-rpc/internal/seagull/secureframe"
	"github.com/v-grabko1999/seagull-rpc/internal/seagull/standard"
	"github.com/v-grabko1999/seagull-rpc/protocol"
)

func TestClientHandshakeRejectsMalformedResponse(t *testing.T) {
	for _, name := range []string{"short-nonce", "long-nonce", "keyid", "oversized"} {
		t.Run(name, func(t *testing.T) {
			pub, _, err := ed25519.GenerateKey(rand.Reader)
			if err != nil {
				t.Fatal(err)
			}
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				u := websocket.Upgrader{}
				conn, err := u.Upgrade(w, r, nil)
				if err != nil {
					return
				}
				defer conn.Close()
				if _, _, err = conn.ReadMessage(); err != nil {
					return
				}
				n := 12
				if name == "short-nonce" {
					n = 11
				}
				if name == "long-nonce" {
					n = 13
				}
				id := "test"
				if name == "keyid" {
					id = strings.Repeat("k", 129)
				}
				resp := protocol.HandshakeResponse{Version: secureframe.Version, Type: "handshake_response", ServerKeyID: id, Timestamp: time.Now().Unix(), ServerNonce: base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{'n'}, n)), ServerEphemeralPub: base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{'e'}, 32))}
				bs, _ := json.Marshal(resp)
				if name == "oversized" {
					bs = append(bs, bytes.Repeat([]byte{' '}, 16<<10)...)
				}
				conn.WriteMessage(websocket.TextMessage, bs)
			}))
			defer srv.Close()
			conn, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(srv.URL, "http"), nil)
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			_, err = (&standard.Client{Trust: rotation.NewTrust(pub, nil)}).Handshake(context.Background(), conn)
			want := "server_nonce"
			if name == "keyid" {
				want = "server_key_id"
			}
			if name == "oversized" {
				want = "read limit"
			}
			if err == nil || !strings.Contains(err.Error(), want) {
				t.Fatalf("malformed response accepted at boundary %s: %v", want, err)
			}
		})
	}
}
