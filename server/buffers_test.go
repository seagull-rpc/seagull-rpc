package server

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/tls"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/v-grabko1999/seagull-rpc/channel/seagull"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport/quic"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport/ws"
	client "github.com/v-grabko1999/seagull-rpc/client"
	"github.com/v-grabko1999/seagull-rpc/internal/drivercontrol"
	"github.com/v-grabko1999/seagull-rpc/rpc"
)

type bufferRequest struct{ Name string }
type bufferReply struct{ Size int64 }

func bufferMethods() *rpc.Registry {
	reg := rpc.NewRegistry()
	rpc.Bind(reg, "Example.Ping", func(r rpc.Request, q *bufferRequest, a *bufferReply) error { a.Size = 42; return nil })
	rpc.BindDuplex(reg, "Example.Echo", func(r rpc.Request, q *bufferRequest, s rpc.Duplex, a *bufferReply) error {
		if _, limited := r.Deadline(); limited {
			panic("stream inherits unary deadline")
		}
		n, err := io.Copy(s, s)
		a.Size = n
		return err
	})
	rpc.BindStream(reg, "Example.Count", func(r rpc.Request, q *bufferRequest, s io.Reader, a *bufferReply) error {
		n, err := io.Copy(io.Discard, s)
		a.Size = n
		return err
	})
	return reg
}

func TestDriverBuffers(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()
	pub, key, _ := ed25519.GenerateKey(nil)
	provider := ws.New(ws.Config{MaxStreamConnections: 2})
	var connections, auth atomic.Int32
	host := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		connections.Add(1)
		provider.Handle()(w, r)
	}))
	defer host.Close()
	srv, _ := New(&diskStorage{root: t.TempDir()}, seagull.NewServer(seagull.ServerConfig{Providers: []transport.Provider{provider}, SignPriv: key, KeyID: "test"}))
	defer srv.Close()
	seen := make(chan *Session, 1)
	perm := rpc.DenyOnly()
	reg := bufferMethods()
	rpc.BindStream(reg, "Example.Budget", func(r rpc.Request, _ *bufferRequest, src io.Reader, a *bufferReply) error {
		until, ok := r.Deadline()
		if ok {
			a.Size = time.Until(until).Milliseconds()
		}
		_, err := io.Copy(io.Discard, src)
		return err
	})
	rpc.BindForward(reg, "VirtualExample.Count", "Example.Count", func(r rpc.Request, q *bufferRequest) error { return nil })
	stopped := make(chan struct{})
	rpc.BindStream(reg, "Example.Wait", func(r rpc.Request, q *bufferRequest, reader io.Reader, a *bufferReply) error {
		<-r.Done()
		close(stopped)
		return r.Err()
	})
	if err := srv.Start(ctx, Config{Registry: reg, Authorize: func(context.Context, []byte) (Authorization, error) {
		auth.Add(1)
		return Authorization{Permission: perm}, nil
	}, OnSession: func(s *Session) { seen <- s }}); err != nil {
		t.Fatal(err)
	}
	c, _ := client.New(seagull.NewClient(seagull.ClientConfig{URL: "ws" + strings.TrimPrefix(host.URL, "http"), Upgrade: "ws", SignPub: pub, KeyID: "test", WS: ws.Config{MaxStreamConnections: 4}}))
	defer c.Close()
	if err := c.Start(ctx, client.Config{Registry: bufferMethods()}); err != nil {
		t.Fatal(err)
	}
	ss := <-seen
	if err := c.Call(ctx, "_seagull.control.driver.ws.reserve", struct{}{}, &struct{}{}); err == nil {
		t.Fatal("private control exposed")
	}
	if err := ss.Endpoint().Controls(drivercontrol.Key{}).SetHandler("_seagull.control.driver.ws.reserve", nil); err == nil {
		t.Fatal("driver handler removable by application")
	}
	q := bufferRequest{"first"}
	// With no caller deadline a stream must not inherit the unary limit.
	streamCtx, stopStream := context.WithCancel(t.Context())
	defer stopStream()
	stream, err := c.OpenStream(streamCtx, "Example.Echo", q)
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	payload := bytes.Repeat([]byte("abc"), 20480)
	if _, err := stream.Write(payload); err != nil {
		t.Fatal(err)
	}
	reply := make([]byte, len(payload))
	if _, err := io.ReadFull(stream, reply); err != nil || !bytes.Equal(payload, reply) {
		t.Fatal(err)
	}
	var answer bufferReply
	if err := c.Call(ctx, "Example.Ping", q, &answer); err != nil || answer.Size != 42 {
		t.Fatal(err)
	}
	count, err := c.OpenStream(ctx, "Example.Count", q)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := count.Write(payload); err != nil {
		t.Fatal(err)
	}
	if err := count.Result(&answer); err != nil || answer.Size != int64(len(payload)) {
		t.Fatal(err, answer)
	}
	if connections.Load() != 3 {
		t.Fatal("expected primary and two additional WS", connections.Load())
	}
	budgetCtx, stopBudget := context.WithTimeout(ctx, 3*time.Second)
	defer stopBudget()
	bounded, err := c.OpenStream(budgetCtx, "Example.Budget", q)
	if err != nil {
		t.Fatal(err)
	}
	if err := bounded.Result(&answer); err != nil || answer.Size <= 0 || answer.Size > 3000 {
		t.Fatal("explicit stream deadline", answer.Size, err)
	}
	count, err = c.OpenStream(ctx, "Example.Count", q)
	if err != nil {
		t.Fatal(err)
	}
	if err := count.Result(&answer); err != nil || connections.Load() != 3 {
		t.Fatal("pool reuse", err, connections.Load())
	}
	file := bytes.NewReader(payload)
	if _, err := c.Upload(ctx, client.UploadOptions{Size: file.Size(), OnProgress: func(n, total int64) {
		if n == 0 {
			return
		}
		if _, err := stream.Write([]byte{42}); err != nil {
			t.Fatal(err)
		}
		if _, err := io.ReadFull(stream, reply[:1]); err != nil || reply[0] != 42 {
			t.Fatal(err)
		}
		if err := c.Call(ctx, "Example.Ping", q, &answer); err != nil || answer.Size != 42 {
			t.Fatal(err)
		}
	}}, file); err != nil {
		t.Fatal(err)
	}
	if connections.Load() != 3 {
		t.Fatal("file must reuse pool", connections.Load())
	}
	// Both slots are full. The driver may reclaim only the idle file socket.
	reverse, err := ss.OpenStream(ctx, "Example.Count", q)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := reverse.Write(payload); err != nil {
		t.Fatal(err)
	}
	if err := reverse.Result(&answer); err != nil || answer.Size != int64(len(payload)) {
		t.Fatal(err, answer)
	}
	if err := stream.Result(&answer); err != nil || answer.Size != int64(len(payload))+1 {
		t.Fatal(err, answer)
	}
	if auth.Load() != 1 || c.Session().ID() != ss.ID() {
		t.Fatal("driver created a new session")
	}
	revoked, err := c.OpenStream(ctx, "Example.Count", q)
	if err != nil {
		t.Fatal(err)
	}
	perm.Deny("Example.Count")
	_, _ = revoked.Write(payload[:1])
	if revoked.Result(&answer) == nil {
		t.Fatal("revoked method completed")
	}
	canceledCtx, stop := context.WithCancel(ctx)
	canceled, err := c.OpenStream(canceledCtx, "Example.Wait", q)
	if err != nil {
		t.Fatal(err)
	}
	stop()
	if _, err = canceled.Read(reply); err != context.Canceled {
		t.Fatal(err)
	}
	canceled.Close()
	select {
	case <-stopped:
	case <-time.After(2 * time.Second):
		t.Fatal("caller cancellation did not reach handler")
	}
	if s, err := c.OpenStream(ctx, "VirtualExample.Count", q); err == nil {
		s.Close()
		t.Fatal("virtual stream bypassed target permission")
	}
	if s, err := c.OpenStream(ctx, "Example.Count", q); err == nil {
		s.Close()
		t.Fatal("stream bypassed permissions")
	}
	if err := c.Call(ctx, "Example.Ping", q, &answer); err != nil {
		t.Fatal(err)
	}
}

func TestQUICNativeBuffers(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	pub, key, _ := ed25519.GenerateKey(nil)
	p := quic.New(quic.Config{ID: "quic", Mode: quic.Direct, ListenAddr: "127.0.0.1:0"})
	b, err := New(unavailableStorage{}, seagull.NewServer(seagull.ServerConfig{Providers: []transport.Provider{p}, SignPriv: key, KeyID: "fixture"}))
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	ready := make(chan *Session, 1)
	if err = b.Start(ctx, Config{Registry: bufferMethods(), Authorize: func(context.Context, []byte) (Authorization, error) { return Authorization{}, nil }, OnSession: func(s *Session) { ready <- s }}); err != nil {
		t.Fatal(err)
	}
	c, err := client.New(seagull.NewClient(seagull.ClientConfig{SignPub: pub, KeyID: "fixture", Providers: []transport.Provider{quic.New(quic.Config{ID: "quic", Mode: quic.Direct, ServerAddr: p.Addr(), TLS: &tls.Config{MinVersion: tls.VersionTLS13, InsecureSkipVerify: true, VerifyPeerCertificate: quic.VerifyCertificateFingerprint(p.Fingerprint())}})}}))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if err = c.Start(ctx, client.Config{Registry: bufferMethods()}); err != nil {
		t.Fatal(err)
	}
	s := <-ready
	for _, open := range []func(context.Context, string, any) (*rpc.Stream, error){c.OpenStream, s.OpenStream} {
		st, err := open(ctx, "Example.Count", bufferRequest{})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := st.Write([]byte("abc")); err != nil {
			t.Fatal(err)
		}
		var out bufferReply
		if err := st.Result(&out); err != nil || out.Size != 3 {
			t.Fatal(err, out)
		}
	}
}
