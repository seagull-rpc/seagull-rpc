package server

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

	"github.com/v-grabko1999/seagull-rpc/internal/seagull/secureframe"
	"github.com/v-grabko1999/seagull-rpc/internal/seagull/standard"
	"github.com/v-grabko1999/seagull-rpc/protocol"
)

func TestHandshakeRejectsOversizedMessageAndNonce(t *testing.T) {
	for _, name := range []string{"empty", "short", "long", "base64", "oversized", "legacy", "dictionary-short", "dictionary-long", "dictionary-uppercase", "dictionary-invalid"} {
		t.Run(name, func(t *testing.T) {
			_, priv, err := ed25519.GenerateKey(rand.Reader)
			if err != nil {
				t.Fatal(err)
			}
			result := make(chan error, 1)
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				u := websocket.Upgrader{}
				conn, err := u.Upgrade(w, r, nil)
				if err != nil {
					result <- err
					return
				}
				defer conn.Close()
				_, err = (&standard.Server{SignPriv: priv, KeyID: "test"}).Handshake(context.Background(), conn)
				result <- err
			}))
			defer srv.Close()
			conn, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(srv.URL, "http"), nil)
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			nonce := bytes.Repeat([]byte{'n'}, 12)
			switch name {
			case "empty":
				nonce = nil
			case "short":
				nonce = nonce[:11]
			case "long":
				nonce = append(nonce, 'n')
			}
			_, pub, err := standard.GenX25519KeyPair()
			if err != nil {
				t.Fatal(err)
			}
			req := protocol.HandshakeRequest{Version: secureframe.Version, Type: "handshake_request", ClientEphemeralPub: base64.StdEncoding.EncodeToString(pub[:]), ClientNonce: base64.StdEncoding.EncodeToString(nonce), Timestamp: time.Now().Unix()}
			switch name {
			case "dictionary-short":
				req.CompressionDictionaryHash = "abc"
			case "dictionary-long":
				req.CompressionDictionaryHash = strings.Repeat("a", 65)
			case "dictionary-uppercase":
				req.CompressionDictionaryHash = strings.Repeat("A", 64)
			case "dictionary-invalid":
				req.CompressionDictionaryHash = strings.Repeat("x", 64)
			}
			if name == "legacy" {
				req.Version = 0
			}
			if name == "base64" {
				req.ClientNonce = "not-base64"
			}
			bs, _ := json.Marshal(req)
			if name == "oversized" {
				bs = append(bs, bytes.Repeat([]byte{' '}, 16<<10)...)
			}
			if err := conn.WriteMessage(websocket.TextMessage, bs); err != nil {
				t.Fatal(err)
			}
			select {
			case err := <-result:
				if err == nil {
					t.Fatal("handshake accepted malformed or oversized input")
				}
			case <-time.After(time.Second):
				t.Fatal("handshake did not reject input")
			}
		})
	}
}
