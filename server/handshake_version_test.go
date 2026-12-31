package server

import (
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

	"github.com/v-grabko1999/seagull-rpc/internal/seagull/standard"
	"github.com/v-grabko1999/seagull-rpc/protocol"
)

func TestHandshakeRejectsPreviousWireVersion(t *testing.T) {
	_, priv, _ := ed25519.GenerateKey(rand.Reader)
	result := make(chan error, 1)
	host := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upgrader := websocket.Upgrader{}
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			result <- err
			return
		}
		defer conn.Close()
		key, err := (&standard.Server{SignPriv: priv, KeyID: "fixture"}).Handshake(context.Background(), conn)
		if key != nil {
			_ = key.(interface{ Close() error }).Close()
		}
		result <- err
	}))
	defer host.Close()
	conn, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(host.URL, "http"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_, pub, _ := standard.GenX25519KeyPair()
	nonce := make([]byte, 12)
	rand.Read(nonce)
	payload, _ := json.Marshal(protocol.HandshakeRequest{Version: 4, Type: "handshake_request", ClientEphemeralPub: base64.StdEncoding.EncodeToString(pub[:]), ClientNonce: base64.StdEncoding.EncodeToString(nonce), Timestamp: time.Now().Unix()})
	if err := conn.WriteMessage(websocket.TextMessage, payload); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-result:
		if err == nil {
			t.Fatal("previous wire version accepted")
		}
	case <-time.After(time.Second):
		t.Fatal("version rejection stalled")
	}
}
