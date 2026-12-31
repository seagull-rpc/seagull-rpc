package protection_test

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/v-grabko1999/seagull-rpc/channel/seagull"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport"
	"github.com/v-grabko1999/seagull-rpc/client"
	"github.com/v-grabko1999/seagull-rpc/rpc"
	"github.com/v-grabko1999/seagull-rpc/server"
)

// pipeProvider illustrates an independent bootstrap-only provider using only
// public APIs. It is deliberately an in-memory test fixture, not a transport.
type pipeHub struct {
	mu                   sync.Mutex
	accept               func(context.Context, transport.FrameConn) error
	serverCtx            context.Context
	serverTLS, clientTLS *tls.Config
	clientWrites         atomic.Int64
}
type pipeProvider struct{ hub *pipeHub }

func (*pipeProvider) ID() string { return "fixture" }
func (p *pipeProvider) StartServer(ctx context.Context, o transport.ServerOptions) (transport.ServerRuntime, error) {
	if o.Accept == nil {
		return nil, errors.New("missing accept")
	}
	p.hub.mu.Lock()
	p.hub.accept = o.Accept
	p.hub.serverCtx = ctx
	p.hub.mu.Unlock()
	return &pipeRuntime{}, nil
}
func (p *pipeProvider) StartClient(ctx context.Context, _ transport.ClientOptions) (transport.ClientRuntime, error) {
	return &pipeRuntime{ctx: ctx, provider: p}, nil
}

type pipeRuntime struct {
	ctx      context.Context
	provider *pipeProvider
	mu       sync.Mutex
	closed   bool
	conns    []net.Conn
}

func (r *pipeRuntime) Bootstrap(ctx context.Context) (transport.FrameConn, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return nil, net.ErrClosed
	}
	r.provider.hub.mu.Lock()
	accept, parent := r.provider.hub.accept, r.provider.hub.serverCtx
	r.provider.hub.mu.Unlock()
	if accept == nil {
		return nil, errors.New("server not started")
	}
	a, b := net.Pipe()
	r.conns = append(r.conns, a)
	var serverFrame, clientFrame transport.FrameConn
	if r.provider.hub.serverTLS != nil {
		serverTLS := tls.Server(b, r.provider.hub.serverTLS)
		clientTLS := tls.Client(a, r.provider.hub.clientTLS)
		serverFrame = &tlsFrame{FrameConn: transport.NewStream(serverTLS, nil), conn: serverTLS}
		clientFrame = &tlsFrame{FrameConn: transport.NewStream(clientTLS, nil), conn: clientTLS, writes: &r.provider.hub.clientWrites}
	} else {
		serverFrame = transport.NewStream(b, nil)
		clientFrame = transport.NewStream(a, nil)
	}
	go func() { defer serverFrame.Close(); _ = accept(parent, serverFrame) }()
	return clientFrame, nil
}
func (r *pipeRuntime) Close() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.closed = true
	for _, c := range r.conns {
		_ = c.Close()
	}
	r.conns = nil
	return nil
}

type pipeMessage struct{ Value string }

func TestIndependentProviderUsesPublicInterfaces(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	hub := &pipeHub{}
	serverProvider := &pipeProvider{hub: hub}
	clientProvider := &pipeProvider{hub: hub}
	registry := rpc.NewRegistry()
	rpc.Bind(registry, "Demo.Echo", func(_ rpc.Request, q *pipeMessage, a *pipeMessage) error { *a = *q; return nil })
	srv, err := server.New(nil, seagull.NewServer(seagull.ServerConfig{Providers: []transport.Provider{serverProvider}, SignPriv: key, KeyID: "fixture"}))
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	sessions := make(chan *server.Session, 1)
	if err := srv.Start(ctx, server.Config{Registry: registry, Authorize: func(context.Context, []byte) (server.Authorization, error) { return server.Authorization{}, nil }, OnSession: func(s *server.Session) { sessions <- s }}); err != nil {
		t.Fatal(err)
	}
	callbacks := rpc.NewRegistry()
	rpc.Bind(callbacks, "Client.Echo", func(_ rpc.Request, q *pipeMessage, a *pipeMessage) error { *a = *q; return nil })
	conn, err := client.New(seagull.NewClient(seagull.ClientConfig{Providers: []transport.Provider{clientProvider}, SignPub: pub, KeyID: "fixture"}))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if err := conn.Start(ctx, client.Config{Registry: callbacks}); err != nil {
		t.Fatal(err)
	}
	var s *server.Session
	select {
	case s = <-sessions:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	var out pipeMessage
	if err := conn.Call(ctx, "Demo.Echo", pipeMessage{Value: "forward"}, &out); err != nil || out.Value != "forward" {
		t.Fatalf("forward %+v %v", out, err)
	}
	if err := s.Call(ctx, "Client.Echo", pipeMessage{Value: "reverse"}, &out); err != nil || out.Value != "reverse" {
		t.Fatalf("reverse %+v %v", out, err)
	}
	old := conn.Session()
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-old.Done():
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if err := conn.Reconnect(ctx); err != nil {
		t.Fatal(err)
	}
	if conn.Session().ID() == old.ID() {
		t.Fatal("reconnect reused logical session")
	}
}

func TestCustomProtectionTLSHandshakeRPCReconnectAndClose(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	serverTLS, clientTLS := testTLSConfig(t)
	hub := &pipeHub{serverTLS: serverTLS, clientTLS: clientTLS}
	serverProvider, clientProvider := &pipeProvider{hub: hub}, &pipeProvider{hub: hub}
	var serverOpened, serverClosed, clientOpened, clientClosed, authorized atomic.Int64
	registry := rpc.NewRegistry()
	rpc.Bind(registry, "Demo.Echo", func(_ rpc.Request, q *pipeMessage, a *pipeMessage) error { *a = *q; return nil })
	sessions := make(chan *server.Session, 2)
	srv, err := server.New(nil, seagull.NewServer(seagull.ServerConfig{Providers: []transport.Provider{serverProvider}, Protection: tlsDriver{opened: &serverOpened, closed: &serverClosed}}))
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	if err := srv.Start(ctx, server.Config{Registry: registry, Authorize: func(_ context.Context, credentials []byte) (server.Authorization, error) {
		authorized.Add(1)
		if string(credentials) != "test-credential" {
			return server.Authorization{}, errors.New("wrong credential")
		}
		return server.Authorization{}, nil
	}, OnSession: func(s *server.Session) { sessions <- s }}); err != nil {
		t.Fatal(err)
	}
	callbacks := rpc.NewRegistry()
	rpc.Bind(callbacks, "Client.Echo", func(_ rpc.Request, q *pipeMessage, a *pipeMessage) error { *a = *q; return nil })
	conn, err := client.New(seagull.NewClient(seagull.ClientConfig{Providers: []transport.Provider{clientProvider}, Protection: tlsDriver{client: true, opened: &clientOpened, closed: &clientClosed}}))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if err := conn.Start(ctx, client.Config{Credentials: []byte("test-credential"), Registry: callbacks}); err != nil {
		t.Fatal(err)
	}
	var session *server.Session
	select {
	case session = <-sessions:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	var out pipeMessage
	if err := conn.Call(ctx, "Demo.Echo", pipeMessage{Value: "forward"}, &out); err != nil || out.Value != "forward" {
		t.Fatalf("forward %+v %v", out, err)
	}
	if err := session.Call(ctx, "Client.Echo", pipeMessage{Value: "reverse"}, &out); err != nil || out.Value != "reverse" {
		t.Fatalf("reverse %+v %v", out, err)
	}
	old := conn.Session()
	if err := session.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-old.Done():
	case <-ctx.Done():
		t.Fatal("session did not close")
	}
	if err := conn.Reconnect(ctx); err != nil {
		t.Fatal(err)
	}
	if conn.Session().ID() == old.ID() {
		t.Fatal("reconnect reused session")
	}
	select {
	case <-sessions:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if err := conn.Close(); err != nil {
		t.Fatal(err)
	}
	deadline := time.NewTimer(time.Second)
	defer deadline.Stop()
	for clientClosed.Load() != 2 || serverClosed.Load() != 2 {
		select {
		case <-deadline.C:
			t.Fatalf("channels opened client/server %d/%d, closed %d/%d", clientOpened.Load(), serverOpened.Load(), clientClosed.Load(), serverClosed.Load())
		case <-time.After(time.Millisecond):
		}
	}
	if clientOpened.Load() != 2 || serverOpened.Load() != 2 || authorized.Load() != 2 {
		t.Fatalf("handshakes client/server %d/%d authorization %d", clientOpened.Load(), serverOpened.Load(), authorized.Load())
	}
}

func TestCustomProtectionHandshakeFailurePrecedesCredentialFrame(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	serverTLS, clientTLS := testTLSConfig(t)
	clientTLS.ServerName = "wrong.test"
	hub := &pipeHub{serverTLS: serverTLS, clientTLS: clientTLS}
	var authorized atomic.Int64
	srv, err := server.New(nil, seagull.NewServer(seagull.ServerConfig{Providers: []transport.Provider{&pipeProvider{hub: hub}}, Protection: tlsDriver{}}))
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	if err := srv.Start(ctx, server.Config{Authorize: func(context.Context, []byte) (server.Authorization, error) {
		authorized.Add(1)
		return server.Authorization{}, nil
	}}); err != nil {
		t.Fatal(err)
	}
	conn, err := client.New(seagull.NewClient(seagull.ClientConfig{Providers: []transport.Provider{&pipeProvider{hub: hub}}, Protection: tlsDriver{client: true}}))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	err = conn.Start(ctx, client.Config{Credentials: []byte("test-credential")})
	if err == nil {
		t.Fatal("unverified TLS accepted")
	}
	if got := hub.clientWrites.Load(); got != 0 {
		t.Fatalf("sent %d framework frames before verification", got)
	}
	if got := authorized.Load(); got != 0 {
		t.Fatalf("authorization invoked %d times", got)
	}
}

func TestCustomProtectionIDMismatchPrecedesAuthorization(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	serverTLS, clientTLS := testTLSConfig(t)
	hub := &pipeHub{serverTLS: serverTLS, clientTLS: clientTLS}
	var authorized atomic.Int64
	srv, err := server.New(nil, seagull.NewServer(seagull.ServerConfig{Providers: []transport.Provider{&pipeProvider{hub: hub}}, Protection: tlsDriver{name: "server-tls"}}))
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	if err := srv.Start(ctx, server.Config{Authorize: func(context.Context, []byte) (server.Authorization, error) {
		authorized.Add(1)
		return server.Authorization{}, nil
	}}); err != nil {
		t.Fatal(err)
	}
	conn, err := client.New(seagull.NewClient(seagull.ClientConfig{Providers: []transport.Provider{&pipeProvider{hub: hub}}, Protection: tlsDriver{client: true, name: "client-tls"}}))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if err := conn.Start(ctx, client.Config{Credentials: []byte("test-credential")}); err == nil {
		t.Fatal("mismatched protection accepted")
	}
	if got := authorized.Load(); got != 0 {
		t.Fatalf("authorization invoked %d times", got)
	}
}
