package client

import (
	"context"
	"crypto/ed25519"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/v-grabko1999/seagull-rpc/channel/seagull"
)

func TestClosedClientNeverDials(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { calls.Add(1); w.WriteHeader(403) }))
	defer srv.Close()
	client, err := New(seagull.NewClient(seagull.ClientConfig{URL: "ws" + strings.TrimPrefix(srv.URL, "http"), KeyID: "test", SignPub: make(ed25519.PublicKey, ed25519.PublicKeySize)}))
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); client.Close() }()
	}
	wg.Wait()
	if err := client.Start(context.Background(), Config{}); err == nil {
		t.Fatal("started a closed client")
	}
	if calls.Load() != 0 {
		t.Fatal("Close before Start did not prevent dialing")
	}
}
