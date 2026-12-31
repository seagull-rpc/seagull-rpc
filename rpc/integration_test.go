package rpc_test

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"errors"
	"io"
	"log"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/v-grabko1999/seagull-rpc/channel/seagull"
	rpcclient "github.com/v-grabko1999/seagull-rpc/client"
	"github.com/v-grabko1999/seagull-rpc/protocol"
	"github.com/v-grabko1999/seagull-rpc/rpc"
	rpcserver "github.com/v-grabko1999/seagull-rpc/server"
)

// ServerService invokes a callback registered on the client endpoint.
type ServerService struct{}

func (s *ServerService) CallClient(req rpc.Request, _ *struct{}, _ *struct{}) error {
	ep := req.Endpoint

	log.Println("[Server] Received a call from the client. Calling ClientFunc on the client")
	var reply struct{}
	return ep.Call("ClientService.ClientFunc", &struct{}{}, &reply)
}

type echoBytes struct{ Data []byte }

func (s *ServerService) Echo(_ rpc.Request, args *echoBytes, reply *echoBytes) error {
	*reply = *args
	return nil
}

func (s *ServerService) Fail(_ rpc.Request, _ *struct{}, _ *struct{}) error {
	return errors.New("batch failure")
}

// ClientService receives the server-initiated callback.
type ClientService struct {
	Done chan struct{}
}

func (c *ClientService) ClientFunc(_ rpc.Request, _ *struct{}, _ *struct{}) error {
	log.Println("[Client] Server called ClientFunc. Signaling Done")
	close(c.Done)
	return nil
}

type unavailableStorage struct{}

func (unavailableStorage) Begin(context.Context, protocol.UploadMeta) (rpcserver.PendingFile, error) {
	return nil, io.ErrClosedPipe
}

func TestBidirectionalRPC(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	pub, priv, _ := ed25519.GenerateKey(rand.Reader)
	done := make(chan struct{})
	registry := rpc.NewRegistry()
	rpc.Bind(registry, "ServerService.CallClient", (&ServerService{}).CallClient)
	rpc.Bind(registry, "ServerService.Echo", (&ServerService{}).Echo)
	rpc.Bind(registry, "ServerService.Fail", (&ServerService{}).Fail)
	link := seagull.NewServer(seagull.ServerConfig{SignPriv: priv, KeyID: "bidirectional-test"})
	host := httptest.NewServer(link.Handle())
	defer host.Close()
	server, _ := rpcserver.New(unavailableStorage{}, link)
	defer server.Close()
	if err := server.Start(ctx, rpcserver.Config{Registry: registry, Authorize: func(context.Context, []byte) (rpcserver.Authorization, error) {
		return rpcserver.Authorization{}, nil
	}}); err != nil {
		t.Fatal(err)
	}
	clientRegistry := rpc.NewRegistry()
	rpc.Bind(clientRegistry, "ClientService.ClientFunc", (&ClientService{Done: done}).ClientFunc)
	client, _ := rpcclient.New(seagull.NewClient(seagull.ClientConfig{URL: "ws" + strings.TrimPrefix(host.URL, "http"), Upgrade: "ws", SignPub: pub, KeyID: "bidirectional-test"}))
	defer client.Close()
	if err := client.Start(ctx, rpcclient.Config{Registry: clientRegistry}); err != nil {
		t.Fatal(err)
	}
	large := echoBytes{Data: bytes.Repeat([]byte{'A'}, 17<<10)}
	var echoed echoBytes
	if err := client.Call(ctx, "ServerService.Echo", &large, &echoed); err != nil || !bytes.Equal(large.Data, echoed.Data) {
		t.Fatalf("RPC larger than handshake limit: %v", err)
	}
	// One RPC request returns three independent results.
	var first, last echoBytes
	batchErrors, batchErr := client.Session().CallBatch(ctx, []rpc.BatchCall{
		{Method: "ServerService.Echo", Args: &echoBytes{Data: []byte{0, 128, 255}}, Reply: &first},
		{Method: "ServerService.Fail", Args: &struct{}{}, Reply: &struct{}{}},
		{Method: "ServerService.Echo", Args: &echoBytes{Data: []byte("last")}, Reply: &last},
	})
	if batchErr != nil {
		t.Fatalf("CallBatch transport: %v", batchErr)
	}
	if len(batchErrors) != 3 || batchErrors[0] != nil || batchErrors[1] == nil || batchErrors[2] != nil {
		t.Fatalf("CallBatch per-operation errors: %v", batchErrors)
	}
	if !bytes.Equal(first.Data, []byte{0, 128, 255}) || !bytes.Equal(last.Data, []byte("last")) {
		t.Fatalf("CallBatch binary replies: %#v %#v", first, last)
	}
	var reply struct{}
	if err := client.Call(ctx, "ServerService.CallClient", &struct{}{}, &reply); err != nil {
		t.Fatal(err)
	}
	select {
	case <-done:
	case <-ctx.Done():
		t.Fatal("server callback not received")
	}
}
