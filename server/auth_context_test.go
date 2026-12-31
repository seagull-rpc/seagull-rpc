package server

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"fmt"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/v-grabko1999/seagull-rpc/channel/seagull"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport"
	wstransport "github.com/v-grabko1999/seagull-rpc/channel/seagull/transport/ws"
	rpcclient "github.com/v-grabko1999/seagull-rpc/client"
	"github.com/v-grabko1999/seagull-rpc/protocol"
)

type authKey struct{}

type authStorage struct{ diskStorage }

func (s *authStorage) Begin(ctx context.Context, meta protocol.UploadMeta) (PendingFile, error) {
	if ctx.Value(authKey{}) != "user-42" {
		return nil, context.Canceled
	}
	return s.diskStorage.Begin(ctx, meta)
}

func TestChannelStorageReceivesAuthorizedContextAndRevocation(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	pub, priv, _ := ed25519.GenerateKey(rand.Reader)
	x := wstransport.New(wstransport.Config{})
	host := httptest.NewServer(x.Handle())
	defer host.Close()
	storage := &authStorage{diskStorage{root: t.TempDir()}}
	server, _ := New(storage, seagull.NewServer(seagull.ServerConfig{Providers: []transport.Provider{x}, SignPriv: priv, KeyID: "fixture"}))
	defer server.Close()
	authCtx, revoke := context.WithCancel(context.WithValue(ctx, authKey{}, "user-42"))
	defer revoke()
	if err := server.Start(ctx, Config{Authorize: func(context.Context, []byte) (Authorization, error) { return Authorization{Context: authCtx}, nil }}); err != nil {
		t.Fatal(err)
	}
	client, _ := rpcclient.New(seagull.NewClient(seagull.ClientConfig{Providers: []transport.Provider{wstransport.New(wstransport.Config{URL: "ws" + strings.TrimPrefix(host.URL, "http")})}, SignPub: pub, KeyID: "fixture"}))
	defer client.Close()
	if err := client.Start(ctx, rpcclient.Config{}); err != nil {
		t.Fatal(err)
	}
	if _, err := client.Upload(ctx, rpcclient.UploadOptions{Size: 3}, bytes.NewReader([]byte("abc"))); err != nil {
		t.Fatal(err)
	}
	revoke()
	select {
	case <-client.Session().Done():
	case <-ctx.Done():
		t.Fatal("revoked session stayed active")
	}
}

func TestChannelAuthorizationCleanupOnDisconnectAndFailedReady(t *testing.T) {
	for _, failedReady := range []bool{false, true} {
		t.Run(fmt.Sprintf("failed_ready_%t", failedReady), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			pub, priv, _ := ed25519.GenerateKey(rand.Reader)
			ws := wstransport.New(wstransport.Config{})
			host := httptest.NewServer(ws.Handle())
			defer host.Close()
			server, _ := New(unavailableStorage{}, seagull.NewServer(seagull.ServerConfig{Providers: []transport.Provider{ws}, SignPriv: priv, KeyID: "fixture"}))
			defer server.Close()
			cleaned := make(chan struct{})
			var calls atomic.Int32
			if err := server.Start(ctx, Config{Authorize: func(parent context.Context, _ []byte) (Authorization, error) {
				authCtx, release := context.WithCancel(parent)
				if failedReady {
					server.Close()
				}
				return Authorization{Context: authCtx, Cleanup: func() {
					release()
					if calls.Add(1) == 1 {
						close(cleaned)
					}
				}}, nil
			}}); err != nil {
				t.Fatal(err)
			}
			client, _ := rpcclient.New(seagull.NewClient(seagull.ClientConfig{Providers: []transport.Provider{wstransport.New(wstransport.Config{URL: "ws" + strings.TrimPrefix(host.URL, "http")})}, SignPub: pub, KeyID: "fixture"}))
			defer client.Close()
			err := client.Start(ctx, rpcclient.Config{})
			if failedReady && err == nil {
				t.Fatal("ready after server close")
			}
			if !failedReady && err != nil {
				t.Fatal(err)
			}
			client.Close()
			select {
			case <-cleaned:
			case <-ctx.Done():
				t.Fatal("authorization cleanup was not called")
			}
			if calls.Load() != 1 {
				t.Fatalf("cleanup calls=%d", calls.Load())
			}
		})
	}
}
