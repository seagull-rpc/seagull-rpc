package seagull_test

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"log"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cloudflare/circl/sign/mldsa/mldsa65"

	"github.com/v-grabko1999/seagull-rpc/channel/seagull"
	rpcclient "github.com/v-grabko1999/seagull-rpc/client"
	"github.com/v-grabko1999/seagull-rpc/rpc"
	rpcserver "github.com/v-grabko1999/seagull-rpc/server"
)

// Test services.

// ServerService runs on the server.
type ServerService struct{}

// An allowed method triggers the client callback.
func (s *ServerService) CallClient(req rpc.Request, _ *struct{}, _ *struct{}) error {
	ep := req.Endpoint

	log.Println("[Server] Received a call from the client. Calling ClientFunc on the client")
	var reply struct{}
	return ep.Call("ClientService.ClientFunc", &struct{}{}, &reply)
}

// Register this method so the test checks policy enforcement before dispatch.
func (s *ServerService) CallClientPerm(req rpc.Request, _ *struct{}, _ *struct{}) error {
	ep := req.Endpoint

	log.Println("[Server] CallClientPerm should have been blocked by policy")
	var reply struct{}
	// The deny list must prevent this method from running.
	return ep.Call("ClientService.ClientFunc", &struct{}{}, &reply)
}

// ClientService tries a forbidden call after the server signals it.
type ClientService struct {
	Done         chan struct{}
	ForbiddenErr chan error
}

// The third argument exposes the RPC endpoint.
func (c *ClientService) ClientFunc(req rpc.Request, _ *struct{}, _ *struct{}) error {
	ep := req.Endpoint

	log.Println("[Client] Received ClientFunc. Trying a forbidden call on the server")

	// Try to call a method denied by the server.
	var reply struct{}
	err := ep.Call("ServerService.CallClientPerm", &struct{}{}, &reply)

	// Report the error to the test.
	select {
	case c.ForbiddenErr <- err:
	default:
	}

	close(c.Done)
	return nil
}

// Check the round trip.

func TestIntegration_ServerAndClient_PublicAPI(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	pub, priv, _ := ed25519.GenerateKey(rand.Reader)
	registry := rpc.NewRegistry()
	rpc.Bind(registry, "ServerService.CallClient", (&ServerService{}).CallClient)
	rpc.Bind(registry, "ServerService.CallClientPerm", (&ServerService{}).CallClientPerm)
	server, host := startIntegrationServer(t, seagull.ServerConfig{SignPriv: priv, KeyID: "test-key-1"}, rpcserver.Config{
		Registry: registry,
		Authorize: func(context.Context, []byte) (rpcserver.Authorization, error) {
			return rpcserver.Authorization{Permission: rpc.DenyOnly("ServerService.CallClientPerm")}, nil
		},
	})
	defer server.Close()
	done := make(chan struct{})
	forbidden := make(chan error, 1)
	clientRegistry := rpc.NewRegistry()
	rpc.Bind(clientRegistry, "ClientService.ClientFunc", (&ClientService{Done: done, ForbiddenErr: forbidden}).ClientFunc)
	client, err := rpcclient.New(seagull.NewClient(seagull.ClientConfig{URL: "ws" + strings.TrimPrefix(host.URL, "http"), SignPub: pub, KeyID: "test-key-1"}))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	if err := client.Start(ctx, rpcclient.Config{Registry: clientRegistry}); err != nil {
		t.Fatal(err)
	}
	var reply struct{}
	if err := client.Call(ctx, "ServerService.CallClient", &struct{}{}, &reply); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-forbidden:
		if err == nil || !strings.Contains(err.Error(), "not permitted") {
			t.Fatalf("deny list not applied: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("callback did not complete")
	}
}

func TestHybridHandshakeRequiresBothPinsAndMatchingProfile(t *testing.T) {
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	pq, sk, err := mldsa65.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	wrongPQ := pq.Bytes()
	wrongPQ[0] ^= 1
	wrongEd := append(ed25519.PublicKey(nil), pub...)
	wrongEd[0] ^= 1
	for _, tc := range []struct {
		name         string
		ed           ed25519.PublicKey
		pin, signing []byte
	}{
		{"v5 client against v6", pub, nil, sk.Bytes()},
		{"v6 client against v5", pub, pq.Bytes(), nil},
		{"wrong ML-DSA pin", pub, wrongPQ, sk.Bytes()},
		{"wrong Ed25519 pin", wrongEd, pq.Bytes(), sk.Bytes()},
		{"empty explicit pin", pub, []byte{}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			var authorized atomic.Bool
			srv, host := startIntegrationServer(t, seagull.ServerConfig{SignPriv: priv, MLDSAPrivateKey: tc.signing, KeyID: "fixture"}, rpcserver.Config{Authorize: func(context.Context, []byte) (rpcserver.Authorization, error) {
				authorized.Store(true)
				return rpcserver.Authorization{}, nil
			}})
			defer srv.Close()
			c, err := rpcclient.New(seagull.NewClient(seagull.ClientConfig{URL: "ws" + strings.TrimPrefix(host.URL, "http"), SignPub: tc.ed, MLDSAPublicKey: tc.pin, KeyID: "fixture"}))
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()
			err = c.Start(ctx, rpcclient.Config{})
			if err == nil || ctx.Err() != nil || authorized.Load() {
				t.Fatalf("expected rejection before authorization, got %v", err)
			}
		})
	}
}
