package tcp_test

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"testing"
	"time"

	"github.com/v-grabko1999/seagull-rpc/channel/seagull"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport/tcp"
	"github.com/v-grabko1999/seagull-rpc/client"
	"github.com/v-grabko1999/seagull-rpc/rpc"
	"github.com/v-grabko1999/seagull-rpc/server"
)

type message struct{ Value string }

func TestTCPBootstrapBidirectionalReconnectAndCancel(t *testing.T) {
	for _, profile := range []string{"plain-tcp", "ice"} {
		t.Run(profile, func(t *testing.T) { testTCPBootstrap(t, profile) })
	}
}

func testTCPBootstrap(t *testing.T, profile string) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	entered := make(chan struct{}, 2)
	release := make(chan struct{})
	bindStreams := func(reg *rpc.Registry) {
		rpc.BindDuplex(reg, "Demo.Stream", func(r rpc.Request, _ *message, stream rpc.Duplex, out *message) error {
			entered <- struct{}{}
			select {
			case <-release:
			case <-r.Done():
				return r.Err()
			}
			if _, err := stream.Write([]byte("reply")); err != nil {
				return err
			}
			data, err := io.ReadAll(stream)
			out.Value = string(data)
			return err
		})
	}
	serverRegistry := rpc.NewRegistry()
	bindStreams(serverRegistry)
	rpc.Bind(serverRegistry, "Demo.Echo", func(_ rpc.Request, q *message, out *message) error { out.Value = q.Value; return nil })
	started := make(chan struct{})
	stopped := make(chan struct{})
	rpc.Bind(serverRegistry, "Demo.Wait", func(r rpc.Request, _ *struct{}, _ *struct{}) error {
		close(started)
		<-r.Done()
		close(stopped)
		return r.Err()
	})
	provider := tcp.New(tcp.Config{ID: profile, ListenAddr: "127.0.0.1:0"})
	srv, err := server.New(nil, seagull.NewServer(seagull.ServerConfig{Providers: []transport.Provider{provider}, SignPriv: key, KeyID: "test"}))
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	sessions := make(chan *server.Session, 2)
	if err := srv.Start(ctx, server.Config{Registry: serverRegistry, Authorize: func(context.Context, []byte) (server.Authorization, error) { return server.Authorization{}, nil }, OnSession: func(s *server.Session) { sessions <- s }}); err != nil {
		t.Fatal(err)
	}
	callbacks := rpc.NewRegistry()
	bindStreams(callbacks)
	rpc.Bind(callbacks, "Client.Echo", func(_ rpc.Request, q *message, out *message) error { out.Value = q.Value; return nil })
	peer := tcp.New(tcp.Config{ID: profile, ServerAddr: provider.Addr().String()})
	conn, err := client.New(seagull.NewClient(seagull.ClientConfig{Providers: []transport.Provider{peer}, SignPub: pub, KeyID: "test"}))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if err := conn.Start(ctx, client.Config{Registry: callbacks}); err != nil {
		t.Fatal(err)
	}
	var session *server.Session
	select {
	case session = <-sessions:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	results := make(chan error, 2)
	for _, open := range []func(context.Context, string, any) (*rpc.Stream, error){conn.OpenStream, session.OpenStream} {
		go func(open func(context.Context, string, any) (*rpc.Stream, error)) {
			stream, err := open(ctx, "Demo.Stream", message{})
			if err != nil {
				results <- err
				return
			}
			defer stream.Close()
			written := make(chan error, 1)
			go func() { _, err := stream.Write([]byte("request")); written <- err }()
			buf := make([]byte, 5)
			if _, err := io.ReadFull(stream, buf); err != nil {
				results <- err
				return
			}
			if string(buf) != "reply" {
				results <- fmt.Errorf("reply %q", buf)
				return
			}
			if err := <-written; err != nil {
				results <- err
				return
			}
			var out message
			if err := stream.Result(&out); err != nil {
				results <- err
				return
			}
			if out.Value != "request" {
				results <- fmt.Errorf("request %q", out.Value)
				return
			}
			results <- nil
		}(open)
	}
	for i := 0; i < 2; i++ {
		select {
		case <-entered:
		case err := <-results:
			t.Fatalf("stream before both handlers: %v", err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	close(release)
	for i := 0; i < 2; i++ {
		select {
		case err := <-results:
			if err != nil {
				t.Fatal(err)
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	if got := session.Stats().Transport; got != profile {
		t.Fatalf("transport=%q", got)
	}
	var reply message
	if err := conn.Call(ctx, "Demo.Echo", message{Value: "forward"}, &reply); err != nil || reply.Value != "forward" {
		t.Fatalf("forward %+v %v", reply, err)
	}
	if err := session.Call(ctx, "Client.Echo", message{Value: "reverse"}, &reply); err != nil || reply.Value != "reverse" {
		t.Fatalf("reverse %+v %v", reply, err)
	}
	callCtx, stopCall := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- conn.Call(callCtx, "Demo.Wait", struct{}{}, &struct{}{}) }()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	stopCall()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("cancel: %v", err)
	}
	select {
	case <-stopped:
	case <-ctx.Done():
		t.Fatal("remote handler not cancelled")
	}
	previous := conn.Session()
	if err := session.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-previous.Done():
	case <-ctx.Done():
		t.Fatal("connection not closed")
	}
	if err := conn.Reconnect(ctx); err != nil {
		t.Fatal(err)
	}
	if conn.Session() == previous || conn.Session().ID() == previous.ID() {
		t.Fatal("reconnect reused session")
	}
	select {
	case <-sessions:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if err := conn.Call(ctx, "Demo.Echo", message{Value: "again"}, &reply); err != nil || reply.Value != "again" {
		t.Fatalf("reconnect %+v %v", reply, err)
	}
	if err := conn.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-conn.Session().Done():
	case <-ctx.Done():
		t.Fatal("client close did not close session")
	}
}

func TestTCPRuntimeCapabilitiesAndClose(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	serverProvider := tcp.New(tcp.Config{ListenAddr: "127.0.0.1:0"})
	accepted := make(chan transport.FrameConn, 1)
	srv, err := serverProvider.StartServer(ctx, transport.ServerOptions{Accept: func(ctx context.Context, c transport.FrameConn) error { accepted <- c; <-ctx.Done(); return ctx.Err() }})
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	if _, ok := srv.(transport.ServerInitiator); ok {
		t.Fatal("bootstrap-only server advertised initiation")
	}
	clientProvider := tcp.New(tcp.Config{ServerAddr: serverProvider.Addr().String()})
	cl, err := clientProvider.StartClient(ctx, transport.ClientOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	if _, ok := cl.(transport.ClientAcceptor); ok {
		t.Fatal("bootstrap-only client advertised acceptance")
	}
	conn, err := cl.Bootstrap(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	select {
	case <-accepted:
	case <-time.After(time.Second):
		t.Fatal("server did not accept")
	}
	cancel()
	_ = conn.SetReadDeadline(time.Now().Add(time.Second))
	if _, _, err := conn.ReadMessage(); err == nil {
		t.Fatal("cancel did not close TCP connection")
	}
	if _, err := cl.Bootstrap(context.Background()); err == nil {
		t.Fatal("closed runtime accepted bootstrap")
	}
}

type acceptingProvider struct {
	transport.Provider
	attempts chan struct{}
}

func (p acceptingProvider) StartClient(ctx context.Context, opts transport.ClientOptions) (transport.ClientRuntime, error) {
	r, err := p.Provider.StartClient(ctx, opts)
	if err != nil {
		return nil, err
	}
	return acceptingRuntime{ClientRuntime: r, attempts: p.attempts}, nil
}

type acceptingRuntime struct {
	transport.ClientRuntime
	attempts chan struct{}
}

func (r acceptingRuntime) AcceptAdditional(context.Context, transport.Signaler) (transport.FrameConn, error) {
	select {
	case r.attempts <- struct{}{}:
	default:
	}
	return nil, errors.New("unexpected offer")
}

func TestBootstrapOnlyServerIsNotOfferedAsUpgrade(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	mainServer := tcp.New(tcp.Config{ID: "main", ListenAddr: "127.0.0.1:0"})
	spareServer := tcp.New(tcp.Config{ID: "spare", ListenAddr: "127.0.0.1:0"})
	srv, err := server.New(nil, seagull.NewServer(seagull.ServerConfig{Providers: []transport.Provider{mainServer, spareServer}, SignPriv: key, KeyID: "test", Priorities: map[string]int{"main": 1, "spare": 2}}))
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	if err := srv.Start(ctx, server.Config{Registry: rpc.NewRegistry(), Authorize: func(context.Context, []byte) (server.Authorization, error) { return server.Authorization{}, nil }}); err != nil {
		t.Fatal(err)
	}
	attempts := make(chan struct{}, 1)
	mainClient := tcp.New(tcp.Config{ID: "main", ServerAddr: mainServer.Addr().String()})
	spareClient := acceptingProvider{Provider: tcp.New(tcp.Config{ID: "spare", ServerAddr: spareServer.Addr().String()}), attempts: attempts}
	conn, err := client.New(seagull.NewClient(seagull.ClientConfig{Providers: []transport.Provider{mainClient, spareClient}, SignPub: pub, KeyID: "test"}))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if err := conn.Start(ctx, client.Config{}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-attempts:
		t.Fatal("bootstrap-only server offered as upgrade")
	case <-time.After(1200 * time.Millisecond):
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if got := conn.Session().Stats().Transport; got != "main" {
		t.Fatalf("active %q", got)
	}
}
