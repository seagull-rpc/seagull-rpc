package server

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/v-grabko1999/seagull-rpc/channel/seagull"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport"
	rtc "github.com/v-grabko1999/seagull-rpc/channel/seagull/transport/webrtc"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport/ws"
	"github.com/v-grabko1999/seagull-rpc/client"
	"github.com/v-grabko1999/seagull-rpc/rpc"
)

type blockedPeer struct {
	transport.PeerDriver
	attempts atomic.Int32
}

func (p *blockedPeer) DialPeer(context.Context, transport.Signaler) (transport.FrameConn, error) {
	p.attempts.Add(1)
	return nil, errors.New("simulated unreachable peer")
}

func TestPeerStreams(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	key, priv, _ := ed25519.GenerateKey(nil)
	w := ws.New(ws.Config{})
	var sockets atomic.Int32
	host := httptest.NewServer(http.HandlerFunc(func(res http.ResponseWriter, r *http.Request) { sockets.Add(1); w.Handle()(res, r) }))
	defer host.Close()
	srv, err := New(unavailableStorage{}, seagull.NewServer(seagull.ServerConfig{Providers: []transport.Provider{w, rtc.New(rtc.Config{HostOnly: true, IncludeLoopback: true})}, Priorities: map[string]int{"ws": 1, "webrtc": 2}, SignPriv: priv, KeyID: "peer"}))
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	perm := rpc.DenyOnly()
	var allow atomic.Bool
	allow.Store(true)
	err = srv.Start(ctx, Config{Registry: bufferMethods(), Authorize: func(context.Context, []byte) (Authorization, error) { return Authorization{Permission: perm}, nil }, AllowPeer: func(from, to *Session, method string) bool { return allow.Load() }})
	if err != nil {
		t.Fatal(err)
	}
	peers := rpc.NewRegistry()
	var invoked atomic.Int32
	rpc.BindDuplex(peers, "Peer.Echo", func(r rpc.Request, in *bufferRequest, stream rpc.Duplex, out *bufferRequest) error {
		invoked.Add(1)
		out.Name = r.PeerID
		if in.Name != "hello" {
			return errors.New("wrong payload")
		}
		_, err := io.Copy(stream, stream)
		return err
	})
	rpc.BindStream(peers, "Peer.Fail", func(r rpc.Request, in *bufferRequest, stream io.Reader, out *bufferRequest) error {
		invoked.Add(1)
		return errors.New("example rejection")
	})
	dial := func(upgrade bool, d ...transport.PeerDriver) *client.Client {
		providers := []transport.Provider{ws.New(ws.Config{URL: "ws" + strings.TrimPrefix(host.URL, "http")})}
		if upgrade {
			providers = append(providers, rtc.New(rtc.Config{IncludeLoopback: true, HostOnly: true}))
		}
		c, err := client.New(seagull.NewClient(seagull.ClientConfig{Providers: providers, SignPub: key, KeyID: "peer", PeerDrivers: d}))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { c.Close() })
		if err = c.Start(ctx, client.Config{Registry: bufferMethods(), PeerRegistry: peers}); err != nil {
			t.Fatal(err)
		}
		if upgrade {
			for c.Session().Stats().Transport != "webrtc" {
				select {
				case <-ctx.Done():
					t.Fatal("WebRTC did not become active")
				case <-time.After(10 * time.Millisecond):
				}
			}
		}
		return c
	}
	driver := rtc.New(rtc.Config{IncludeLoopback: true, HostOnly: true})
	a, b := dial(true, driver), dial(true, driver)
	run := func(from, to *client.Client, want string) {
		t.Helper()
		s, err := from.OpenPeerStream(ctx, to.Session().ID(), "Peer.Echo", bufferRequest{"hello"})
		if err != nil {
			t.Fatal(err)
		}
		defer s.Close()
		if s.Route != want {
			t.Fatalf("route %s, want %s", s.Route, want)
		}
		data := bytes.Repeat([]byte("test"), 35000)
		if _, err = s.Write(data); err != nil {
			t.Fatal(err)
		}
		var ping bufferReply
		if err = from.Call(ctx, "Example.Ping", bufferRequest{}, &ping); err != nil || ping.Size != 42 {
			t.Fatal(err, ping)
		}
		reply := make([]byte, len(data))
		if _, err = io.ReadFull(s, reply); err != nil || !bytes.Equal(data, reply) {
			t.Fatal("echo", err)
		}
		var out bufferRequest
		if err = s.Result(&out); err != nil || out.Name != from.Session().ID() {
			t.Fatal(err, out)
		}
	}
	run(a, b, "webrtc")
	if sockets.Load() != 2 {
		t.Fatal("unexpected proxy on direct call")
	}
	blocked := &blockedPeer{PeerDriver: driver}
	c := dial(true, blocked)
	run(c, b, "relay")
	if blocked.attempts.Load() != 1 || sockets.Load() != 3 {
		t.Fatal("not direct-first", blocked.attempts.Load(), sockets.Load())
	}
	// Both clients can negotiate a peer link, but their active driver is WS.
	wsOnly := dial(false, blocked)
	run(b, wsOnly, "relay")
	run(wsOnly, dial(false, driver), "relay")
	if blocked.attempts.Load() != 1 {
		t.Fatal("WebSocket attempted to negotiate a separate direct driver")
	}
	if invoked.Load() != 4 {
		t.Fatal("duplicate delivery")
	}
	fail, err := a.OpenPeerStream(ctx, b.Session().ID(), "Peer.Fail", bufferRequest{})
	if err == nil && fail.Result(nil) == nil {
		t.Fatal("expected failure")
	}
	if invoked.Load() != 5 {
		t.Fatal("late failure was replayed")
	}
	deny := func(id, name string) {
		t.Helper()
		if st, e := a.OpenPeerStream(ctx, id, name, bufferRequest{}); e == nil {
			st.Close()
			t.Fatal("unauthorized peer", name)
		}
	}
	deny(a.Session().ID(), "Peer.Echo")
	deny(b.Session().ID(), "Example.Echo")
	deny(b.Session().ID(), "_seagull.control.driver.peer.plan")
	deny("unknown", "Peer.Echo")
	allow.Store(false)
	deny(b.Session().ID(), "Peer.Echo")
	allow.Store(true)
	perm.Deny("Peer.Echo")
	deny(b.Session().ID(), "Peer.Echo")
}
