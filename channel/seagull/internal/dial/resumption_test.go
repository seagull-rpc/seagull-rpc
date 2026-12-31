package dial

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"github.com/v-grabko1999/seagull-rpc/channel/seagull/rotation"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport"
	wstransport "github.com/v-grabko1999/seagull-rpc/channel/seagull/transport/ws"
	"github.com/v-grabko1999/seagull-rpc/protocol"
)

func TestResumptionTicketLifecycle(t *testing.T) {
	ready := protocol.BootstrapReady{ResumeID: "first", ResumeSecret: bytes.Repeat([]byte{7}, 32), ResumeExpiresAt: time.Now().Add(time.Minute).Unix()}
	client := &Client{}
	if err := client.rememberResumptionTicket("ws", ready, ""); err != nil {
		t.Fatal(err)
	}
	stored := client.ticket
	copy := client.readResumptionTicket("ws")
	if copy == stored || copy == nil || copy.id != ready.ResumeID {
		t.Fatal("attempt did not receive a copy of the ticket")
	}
	if client.readResumptionTicket("quic") != nil {
		t.Fatal("resumption allowed outside WebSocket bootstrap")
	}
	client.ClearResumption()
	if client.ticket != nil || stored.secret != [32]byte{} || copy.secret == [32]byte{} {
		t.Fatal("clearing the in-memory secret affected the active attempt")
	}
	ready.ResumeID = "late"
	if err := client.rememberResumptionTicket("ws", ready, "first"); err != nil {
		t.Fatal(err)
	}
	if client.ticket != nil {
		t.Fatal("late resumption restored a cleared ticket")
	}
	ready.ResumeID = "new"
	if err := client.rememberResumptionTicket("ws", ready, ""); err != nil {
		t.Fatal(err)
	}
	stored = client.ticket
	client.discardResumptionTicket("old")
	if client.ticket != stored {
		t.Fatal("stale attempt cleared a newer ticket")
	}
	client.ticket.expiresAt = time.Now().Add(-time.Second).Unix()
	if client.readResumptionTicket("ws") != nil || stored.secret != [32]byte{} {
		t.Fatal("expired secret was retained")
	}
	if err := client.rememberResumptionTicket("ws", ready, ""); err != nil {
		t.Fatal(err)
	}
	stored = client.ticket
	client.Close()
	if client.ticket != nil || stored.secret != [32]byte{} {
		t.Fatal("Close retained the ticket")
	}
	if err := client.rememberResumptionTicket("ws", ready, ""); err == nil || client.ticket != nil {
		t.Fatal("Close allowed a late write")
	}
	clear(copy.secret[:])

	disabled := &Client{config: options{Config: Config{DisableResumption: true}}}
	if err := disabled.rememberResumptionTicket("ws", ready, ""); err != nil || disabled.ticket != nil {
		t.Fatal("DisableResumption ignored")
	}
	for _, invalid := range []protocol.BootstrapReady{
		{ResumeID: "partial"},
		{ResumeSecret: ready.ResumeSecret, ResumeExpiresAt: ready.ResumeExpiresAt},
		{ResumeID: strings.Repeat("x", 129), ResumeSecret: ready.ResumeSecret, ResumeExpiresAt: ready.ResumeExpiresAt},
		{ResumeID: "expired", ResumeSecret: ready.ResumeSecret, ResumeExpiresAt: time.Now().Add(-time.Second).Unix()},
	} {
		if err := (&Client{}).rememberResumptionTicket("ws", invalid, ""); err == nil {
			t.Fatal("accepted an unusable server ticket")
		}
	}
}

func TestResumptionDoesNotFallbackOnIdentityOrCancellation(t *testing.T) {
	for _, mode := range []string{"key", "cancel"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			pub, _, err := ed25519.GenerateKey(rand.Reader)
			if err != nil {
				t.Fatal(err)
			}
			var connections atomic.Int32
			host := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				connections.Add(1)
				conn, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
				if err != nil {
					return
				}
				defer conn.Close()
				_, data, err := conn.ReadMessage()
				if err != nil {
					return
				}
				var req protocol.HandshakeRequest
				if json.Unmarshal(data, &req) != nil || req.ResumptionID != "cached" || req.ResumptionProof == "" {
					t.Error("attempt did not send the cached proof")
				}
				if mode == "cancel" {
					cancel()
					return
				}
				conn.WriteJSON(protocol.HandshakeResponse{Version: 5, Type: "handshake_response", ServerKeyID: "other", Timestamp: time.Now().Unix()})
			}))
			defer host.Close()
			provider := wstransport.New(wstransport.Config{URL: "ws" + strings.TrimPrefix(host.URL, "http")})
			client, err := New(Config{SignPub: pub, KeyID: "fixture"}, []transport.Provider{provider})
			if err != nil {
				t.Fatal(err)
			}
			defer client.Close()
			runtime, err := provider.StartClient(context.Background(), transport.ClientOptions{})
			if err != nil {
				t.Fatal(err)
			}
			client.started, client.ctx = true, context.Background()

			client.trust = rotation.NewTrust(pub, nil)
			client.runtimes[provider.ID()] = runtime
			client.ticket = &resumptionTicket{id: "cached", expiresAt: time.Now().Add(time.Minute).Unix(), secret: [32]byte{7}}
			err = client.Reconnect(ctx)
			if mode == "key" && !errors.Is(err, ErrServerKey) {
				t.Fatalf("lost key error type: %v", err)
			}
			if mode == "cancel" && !errors.Is(err, context.Canceled) {
				t.Fatalf("lost cancellation: %v", err)
			}
			if connections.Load() != 1 || client.ticket == nil || client.ticket.id != "cached" {
				t.Fatal("identity failure or cancellation triggered fallback or cleared the ticket")
			}
		})
	}
}
