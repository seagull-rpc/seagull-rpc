package standard

import (
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"github.com/v-grabko1999/seagull-rpc/channel/seagull/rotation"
	"github.com/v-grabko1999/seagull-rpc/internal/compress"
	"github.com/v-grabko1999/seagull-rpc/protocol"
)

func TestClientCompressionHandshakeAuthenticatesBothHashes(t *testing.T) {
	dict, err := os.ReadFile("../../../protocol/testdata/v5/seagull.dict")
	if err != nil {
		t.Fatal(err)
	}
	for _, mode := range []string{"default", "match", "decline", "offered-stripped", "selected-stripped", "unoffered", "malformed", "wrong-key", "wrong-keyid"} {
		t.Run(mode, func(t *testing.T) {
			configured := dict
			if mode == "default" {
				configured = nil
			}
			pub, priv, err := ed25519.GenerateKey(rand.Reader)
			if err != nil {
				t.Fatal(err)
			}
			keys := make(chan []byte, 1)
			host := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				upgrader := websocket.Upgrader{}
				conn, err := upgrader.Upgrade(w, r, nil)
				if err != nil {
					t.Error(err)
					return
				}
				defer conn.Close()
				var req protocol.HandshakeRequest
				if err := conn.ReadJSON(&req); err != nil {
					t.Error(err)
					return
				}
				if req.Version != 5 || req.CompressionDictionaryHash != compress.DictionaryHash(configured) {
					t.Error("client omitted its dictionary version or hash")
				}
				serverPrivate, serverPublic, err := GenX25519KeyPair()
				if err != nil {
					t.Error(err)
					return
				}
				defer clear(serverPrivate[:])
				clientBytes, _ := base64.StdEncoding.DecodeString(req.ClientEphemeralPub)
				var clientPublic [32]byte
				copy(clientPublic[:], clientBytes)
				clientNonce, _ := base64.StdEncoding.DecodeString(req.ClientNonce)
				serverNonce := bytes.Repeat([]byte{3}, 12)
				ts := time.Now().Unix()
				offered, selected := req.CompressionDictionaryHash, req.CompressionDictionaryHash
				if mode == "decline" || mode == "offered-stripped" {
					selected = ""
				}
				if mode == "offered-stripped" {
					offered = ""
				}
				if mode == "unoffered" {
					selected = strings.Repeat("a", 64)
				}
				transcript := HandshakeTranscript(serverPublic, clientPublic, clientNonce, serverNonce, "test", req.Timestamp, ts, offered, selected)
				response := protocol.HandshakeResponse{Version: 5, Type: "handshake_response", ServerEphemeralPub: base64.StdEncoding.EncodeToString(serverPublic[:]), ServerNonce: base64.StdEncoding.EncodeToString(serverNonce), ServerKeyID: "test", Timestamp: ts, CompressionDictionaryHash: selected, Signature: base64.StdEncoding.EncodeToString(ed25519.Sign(priv, transcript))}
				if mode == "selected-stripped" {
					response.CompressionDictionaryHash = ""
				}
				if mode == "malformed" {
					response.CompressionDictionaryHash = "invalid"
				}
				if err := conn.WriteJSON(response); err != nil {
					t.Error(err)
					return
				}
				dh, err := X25519DH(serverPrivate, clientPublic)
				if err != nil {
					t.Error(err)
					return
				}
				defer clear(dh[:])
				key, err := DeriveSessionKey(dh[:], clientNonce, serverNonce, "test", req.Timestamp, ts, offered, selected)
				if err != nil {
					t.Error(err)
					return
				}
				keys <- key
			}))
			defer host.Close()
			conn, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(host.URL, "http"), nil)
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			pinned, expectedID := pub, "test"
			if mode == "wrong-key" {
				pinned, _, _ = ed25519.GenerateKey(rand.Reader)
			}
			if mode == "wrong-keyid" {
				expectedID = "old-server"
			}
			result, err := performClientHandshake(conn, rotation.NewTrust(pinned, nil), expectedID, nil, configured, nil)
			valid := mode == "default" || mode == "match" || mode == "decline"
			if !valid {
				if err == nil {
					t.Fatal("accepted altered dictionary negotiation")
				}
				if (mode == "wrong-key" || mode == "wrong-keyid") && !strings.Contains(err.Error(), "verify the RPC server key") {
					t.Fatalf("handshake did not explain the key mismatch: %v", err)
				}
				if (strings.HasSuffix(mode, "stripped") || mode == "wrong-key" || mode == "wrong-keyid") && !errors.Is(err, ErrServerKey) {
					t.Fatalf("signature verification did not reject the change: %v", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			defer clear(result.Key)
			select {
			case serverKey := <-keys:
				defer clear(serverKey)
				if !bytes.Equal(result.Key, serverKey) {
					t.Fatal("dictionary negotiation produced different session keys")
				}
			case <-time.After(time.Second):
				t.Fatal("server handshake did not complete")
			}
			if mode == "match" && !bytes.Equal(result.Dictionary, dict) || mode != "match" && len(result.Dictionary) != 0 {
				t.Fatal("client selected a dictionary that was not negotiated")
			}
		})
	}
}

func TestDictionaryHashFieldsOmitEmptyValues(t *testing.T) {
	for _, value := range []any{protocol.HandshakeRequest{}, protocol.HandshakeResponse{}} {
		encoded, err := json.Marshal(value)
		if err != nil {
			t.Fatal(err)
		}
		if bytes.Contains(encoded, []byte("compression_dictionary_hash")) {
			t.Fatal("handshake included an empty dictionary hash")
		}
	}
}
