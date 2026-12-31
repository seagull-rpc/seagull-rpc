package seagull_test

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cloudflare/circl/sign/mldsa/mldsa65"
	"github.com/gorilla/websocket"

	"github.com/v-grabko1999/seagull-rpc/channel"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull/rotation"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport/ws"
	"github.com/v-grabko1999/seagull-rpc/client"
	"github.com/v-grabko1999/seagull-rpc/protocol"
	"github.com/v-grabko1999/seagull-rpc/rpc"
	"github.com/v-grabko1999/seagull-rpc/server"
)

// Observe only handshake framing on the real WS transport. Payload and signing
// verification still run through the production client and server unchanged.
type rotationObservation struct {
	mu           sync.Mutex
	request      protocol.HandshakeRequest
	responses    []protocol.HandshakeResponse
	binaryWrites int
}
type rotationProvider struct {
	transport.Provider
	observation *rotationObservation
}
type rotationRuntime struct {
	transport.ClientRuntime
	observation *rotationObservation
}
type rotationConn struct {
	transport.FrameConn
	observation *rotationObservation
}

func (p rotationProvider) StartClient(ctx context.Context, options transport.ClientOptions) (transport.ClientRuntime, error) {
	r, err := p.Provider.StartClient(ctx, options)
	if err != nil {
		return nil, err
	}
	return rotationRuntime{r, p.observation}, nil
}
func (r rotationRuntime) Bootstrap(ctx context.Context) (transport.FrameConn, error) {
	c, err := r.ClientRuntime.Bootstrap(ctx)
	if err != nil {
		return nil, err
	}
	return rotationConn{c, r.observation}, nil
}
func (c rotationConn) ReadMessage() (int, []byte, error) {
	kind, data, err := c.FrameConn.ReadMessage()
	if err == nil && kind == websocket.TextMessage {
		var response protocol.HandshakeResponse
		if json.Unmarshal(data, &response) == nil {
			c.observation.mu.Lock()
			c.observation.responses = append(c.observation.responses, response)
			c.observation.mu.Unlock()
		}
	}
	return kind, data, err
}
func (c rotationConn) WriteMessage(kind int, data []byte) error {
	c.observation.mu.Lock()
	if kind == websocket.TextMessage {
		_ = json.Unmarshal(data, &c.observation.request)
	} else if kind == websocket.BinaryMessage {
		c.observation.binaryWrites++
	}
	c.observation.mu.Unlock()
	return c.FrameConn.WriteMessage(kind, data)
}

func TestLoopbackRotationBatchesHybridAndReset(t *testing.T) {
	_, first, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	current, err := rotation.Open(first.Seed())
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 34; i++ {
		_, next, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		raw, err := current.Rotate(next)
		if err != nil {
			t.Fatal(err)
		}
		current, err = rotation.Open(raw)
		clear(raw)
		if err != nil {
			t.Fatal(err)
		}
	}
	old, err := rotation.Open(first.Seed())
	if err != nil {
		t.Fatal(err)
	}
	_, resetKey, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	reset, err := rotation.Open(resetKey.Seed())
	if err != nil {
		t.Fatal(err)
	}
	pq, pqSecret, err := mldsa65.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}

	for _, hybrid := range []bool{false, true} {
		t.Run(fmt.Sprintf("hybrid=%t", hybrid), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			store := rotation.FileStore{Dir: filepath.Join(t.TempDir(), "trust")}
			pin := first.Public().(ed25519.PublicKey)
			var publicPQ, privatePQ []byte
			version := 5
			if hybrid {
				publicPQ, privatePQ, version = pq.Bytes(), pqSecret.Bytes(), 6
			}

			start := func(t *testing.T, signer rotation.Signer, authorizations *atomic.Int32) string {
				t.Helper()
				registry := rpc.NewRegistry()
				rpc.Bind(registry, "Rotation.Ping", func(_ rpc.Request, _ *struct{}, reply *struct{ OK bool }) error { reply.OK = true; return nil })
				_, host := startIntegrationServer(t, seagull.ServerConfig{SignPriv: signer.Key, KeyHistory: signer.History, MLDSAPrivateKey: privatePQ, KeyID: "rotation-test"}, server.Config{Registry: registry,
					Authorize: func(_ context.Context, credentials []byte) (server.Authorization, error) {
						authorizations.Add(1)
						if string(credentials) != "synthetic credential" {
							return server.Authorization{}, errors.New("unexpected credentials")
						}
						return server.Authorization{}, nil
					},
				})
				return "ws" + strings.TrimPrefix(host.URL, "http")
			}
			connect := func(t *testing.T, url string) (*client.Client, *rotationObservation, error) {
				t.Helper()
				observed := &rotationObservation{}
				provider := rotationProvider{Provider: ws.New(ws.Config{URL: url}), observation: observed}
				c, err := client.New(seagull.NewClient(seagull.ClientConfig{Providers: []transport.Provider{provider}, SignPub: pin, MLDSAPublicKey: publicPQ, KeyID: "rotation-test", KeyStore: store, DisableResumption: true}))
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = c.Close() })
				err = c.Start(ctx, client.Config{Credentials: []byte("synthetic credential")})
				return c, observed, err
			}
			var accepted atomic.Int32
			url := start(t, current, &accepted)
			c, obs, err := connect(t, url)
			if err != nil {
				t.Fatalf("rotated handshake: %v", err)
			}
			var reply struct{ OK bool }
			if err := c.Call(ctx, "Rotation.Ping", &struct{}{}, &reply); err != nil || !reply.OK {
				t.Fatalf("RPC after rotation: %+v, %v", reply, err)
			}
			c.Close()
			obs.mu.Lock()
			if obs.request.TrustedKey != base64.StdEncoding.EncodeToString(pin) || len(obs.responses) != 2 || obs.responses[0].Type != "key_rotation" || obs.responses[0].Version != version || len(obs.responses[0].KeyProof) != rotation.BatchSize || obs.responses[1].Type != "handshake_response" || obs.responses[1].Version != version || len(obs.responses[1].KeyProof) != 2*rotation.RecordSize {
				t.Fatalf("unexpected rotation frames: request=%s responses=%+v", obs.request.TrustedKey, obs.responses)
			}
			obs.mu.Unlock()
			if accepted.Load() != 1 {
				t.Fatalf("authorizations: %d", accepted.Load())
			}

			// A new client instance follows the persisted public chain from the embedded pin.
			restarted, again, err := connect(t, url)
			if err != nil {
				t.Fatalf("restart with stored trust: %v", err)
			}
			restarted.Close()
			again.mu.Lock()
			if again.request.TrustedKey != base64.StdEncoding.EncodeToString(current.Key.Public().(ed25519.PublicKey)) || len(again.responses) != 1 || len(again.responses[0].KeyProof) != 0 {
				t.Fatalf("stored trust not reused: %+v", again.responses)
			}
			again.mu.Unlock()
			if accepted.Load() != 2 {
				t.Fatalf("restart authorizations: %d", accepted.Load())
			}

			for name, signer := range map[string]rotation.Signer{"reset": reset, "old": old} {
				t.Run(name, func(t *testing.T) {
					var rejected atomic.Int32
					_, observed, err := connect(t, start(t, signer, &rejected))
					if !errors.Is(err, channel.ErrServerKey) {
						t.Fatalf("expected ErrServerKey, got %v", err)
					}
					observed.mu.Lock()
					defer observed.mu.Unlock()
					if rejected.Load() != 0 || observed.binaryWrites != 0 || len(observed.responses) != 1 || observed.responses[0].Type != "unknown_server_key" {
						t.Fatalf("rejection did not precede bootstrap: authorize=%d binary=%d responses=%+v", rejected.Load(), observed.binaryWrites, observed.responses)
					}
				})
			}
		})
	}
}
