package standard

import (
	"bytes"
	"crypto/ed25519"
	"crypto/hmac"
	"crypto/rand"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/cloudflare/circl/sign/mldsa/mldsa65"
	"github.com/gorilla/websocket"

	"github.com/v-grabko1999/seagull-rpc/channel/seagull/rotation"
)

// Exercise both production handshake implementations with one stable server
// identity. Never include session keys, ticket material or their hashes in logs.
func TestNewSessionKeys(t *testing.T) {
	for _, name := range []string{"v5", "v6"} {
		t.Run(name, func(t *testing.T) {
			pub, priv, err := ed25519.GenerateKey(rand.Reader)
			if err != nil {
				t.Fatal(err)
			}
			defer clear(priv)
			cfg := &Server{SignPriv: priv, KeyID: "server"}
			var pin []byte
			if name == "v6" {
				pqPub, pqPriv, err := mldsa65.GenerateKey(rand.Reader)
				if err != nil {
					t.Fatal(err)
				}
				pin, cfg.MLDSAPrivateKey = pqPub.Bytes(), pqPriv.Bytes()
				defer clear(cfg.MLDSAPrivateKey)
			}
			ticket := ResumeTicket{ID: "one-use", Identity: "test"}
			rand.Read(ticket.Secret[:])
			defer clear(ticket.Secret[:])
			cfg.Consume = func(id string, proof, message []byte) (ResumeTicket, error) {
				if id != ticket.ID || !hmac.Equal(proof, ResumptionMAC(ticket.Secret[:], message)) {
					return ResumeTicket{}, errors.New("unexpected test ticket")
				}
				return ticket, nil
			}
			serverResult := make(chan *handshakeResult, 1)
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				conn, err := new(websocket.Upgrader).Upgrade(w, r, nil)
				if err != nil {
					t.Error(err)
					return
				}
				defer conn.Close()
				result, err := performServerHandshake(conn, cfg)
				if err != nil {
					t.Error(err)
					return
				}
				serverResult <- result
			}))
			defer srv.Close()
			trust := rotation.NewTrust(pub, nil)
			var previous [][]byte
			for _, resume := range []*ResumeTicket{nil, nil, &ticket} {
				conn, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(srv.URL, "http"), nil)
				if err != nil {
					t.Fatal(err)
				}
				local, err := performClientHandshake(conn, trust, cfg.KeyID, pin, nil, resume)
				conn.Close()
				if err != nil {
					t.Fatal(err)
				}
				defer clear(local.Key)
				select {
				case remote := <-serverResult:
					defer clear(remote.Key)
					if remote.ResumeUsed != (resume != nil) || local.ResumeUsed != remote.ResumeUsed {
						t.Fatal("unexpected handshake mode")
					}
					if len(local.Key) == 0 || !bytes.Equal(local.Key, remote.Key) {
						t.Fatal("session peers did not agree")
					}
				case <-time.After(2 * time.Second):
					t.Fatal("server did not complete handshake")
				}
				for _, key := range previous {
					if bytes.Equal(key, local.Key) {
						t.Fatal("different sessions reused a traffic key")
					}
				}
				previous = append(previous, local.Key)
			}
		})
	}
}
