package client

import (
	"crypto/ed25519"
	"strings"
	"testing"

	"github.com/v-grabko1999/seagull-rpc/channel/seagull"
)

func TestStartReportsRemoteWebSocketPolicy(t *testing.T) {
	c, err := New(seagull.NewClient(seagull.ClientConfig{URL: "ws://192.0.2.3/rpc", KeyID: "test", SignPub: make(ed25519.PublicKey, ed25519.PublicKeySize)}))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	err = c.Start(t.Context(), Config{})
	if err == nil || !strings.Contains(err.Error(), "requires WSS") || strings.Contains(err.Error(), "%!") {
		t.Fatalf("expected WebSocket rejection reason, got %v", err)
	}
}
