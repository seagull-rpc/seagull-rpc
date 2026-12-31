package server

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"errors"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/v-grabko1999/seagull-rpc/channel/seagull"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport/quic"
	wstransport "github.com/v-grabko1999/seagull-rpc/channel/seagull/transport/ws"
	rpcclient "github.com/v-grabko1999/seagull-rpc/client"
	"github.com/v-grabko1999/seagull-rpc/internal/compress"
	"github.com/v-grabko1999/seagull-rpc/internal/seagull/wire"
	rpc "github.com/v-grabko1999/seagull-rpc/rpc"
)

func TestChannelServerMigratesWSIntoICEQUIC(t *testing.T) {
	t.Run("v6", func(t *testing.T) {
		pub, priv := hybridKeys(t)
		testChannelServerMigratesWSIntoICEQUIC(t, compressionDictionary(t, 0), pub, priv)
	})
	t.Run("default", func(t *testing.T) { testChannelServerMigratesWSIntoICEQUIC(t, nil, nil, nil) })
	t.Run("dictionary", func(t *testing.T) { testChannelServerMigratesWSIntoICEQUIC(t, compressionDictionary(t, 0), nil, nil) })
}

func testChannelServerMigratesWSIntoICEQUIC(t *testing.T, dictionary, pqPub, pqPriv []byte) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	pub, priv, _ := ed25519.GenerateKey(rand.Reader)
	ws := wstransport.New(wstransport.Config{ID: "ws"})
	host := httptest.NewServer(ws.Handle())
	defer host.Close()
	ice := quic.Config{ID: "ice", Mode: quic.ICE, BindIP: "127.0.0.1", IncludeLoopback: true}
	server, err := New(unavailableStorage{}, seagull.NewServer(seagull.ServerConfig{Providers: []transport.Provider{ws, quic.New(ice)}, SignPriv: priv, KeyID: "fixture", MLDSAPrivateKey: pqPriv, Priorities: map[string]int{"ws": 1, "ice": 2}}), testCompression(dictionary))
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	registry := rpc.NewRegistry()
	rpc.Bind(registry, "ChannelEchoService.Echo", (&ChannelEchoService{}).Echo)
	seen := make(chan *Session, 1)
	config := Config{Registry: registry,
		Authorize: func(context.Context, []byte) (Authorization, error) { return Authorization{}, nil },
		OnSession: func(s *Session) { seen <- s },
	}
	err = server.Start(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	client, _ := rpcclient.New(seagull.NewClient(seagull.ClientConfig{SignPub: pub, KeyID: "fixture", MLDSAPublicKey: pqPub, Providers: []transport.Provider{wstransport.New(wstransport.Config{ID: "ws", URL: "ws" + strings.TrimPrefix(host.URL, "http")}), quic.New(ice)}}))
	defer client.Close()
	if err := client.Start(ctx, rpcclient.Config{DictionaryStore: &dictionaryStore{data: dictionary}}); err != nil {
		t.Fatal(err)
	}
	initial := client.Session()
	endpoint := initial.Endpoint()
	var serverSession *Session
	select {
	case serverSession = <-seen:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	for initial.Stats().Transport != "ice" || serverSession.Stats().Transport != "ice" {
		select {
		case <-ctx.Done():
			t.Fatal("server did not migrate to ICE/QUIC")
		case <-time.After(time.Millisecond):
		}
	}
	if current := serverSession.Stats(); current.ID != serverSession.ID() || current.RemoteAddr == "" || current.Transport != "ice" {
		t.Fatalf("route metadata lost: %+v", current)
	}
	for {
		clientRoute, clientOK := sessionEngine(initial).Active()
		serverRoute, serverOK := sessionEngine(serverSession).Active()
		want := compress.DictionaryHash(dictionary)
		wantStats := rpc.CompressionStat{Known: true, Enabled: true, Algorithm: "zstd", DictionaryHash: want}
		if clientOK && serverOK && clientRoute.Codec.(*wire.Channel).DictionaryHash() == want && serverRoute.Codec.(*wire.Channel).DictionaryHash() == want && serverSession.Endpoint().CompressionStats() == wantStats && initial.Endpoint().CompressionStats() == wantStats {
			break
		}
		select {
		case <-time.After(time.Millisecond):
		case <-ctx.Done():
			t.Fatal("migration did not activate the dictionary on both peers")
		}
	}
	if initial != client.Session() || initial.Endpoint() != endpoint || initial.ID() != serverSession.ID() {
		t.Fatal("migration recreated RPC session")
	}
	active, _ := sessionEngine(client.Session()).Active()
	if got := active.Codec.(*wire.Channel).DictionaryHash(); got != compress.DictionaryHash(dictionary) {
		t.Fatalf("migration lost the dictionary: %q", got)
	}
	value := strings.Repeat("migrated", 512)
	var reply ChannelEchoReply
	if err := client.Call(ctx, "ChannelEchoService.Echo", &ChannelEchoArgs{Value: value}, &reply); err != nil {
		t.Fatal(err)
	}
	if reply.Value != value {
		t.Fatal("new channel lost RPC")
	}
	for {

		open := 0
		for _, c := range sessionEngine(serverSession).Channels() {
			if c.Healthy {
				open++
			}
		}

		if open == 1 {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("old WS was not closed after drain")
		case <-time.After(time.Millisecond):
		}
	}
	if err := serverSession.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-serverSession.Done():
	case <-ctx.Done():
		t.Fatal("closing the session did not signal completion")
	}
}

type failingCandidate struct {
	transport.Provider
	attempts chan struct{}
}

type failingCandidateRuntime struct {
	transport.ServerRuntime
	attempts chan struct{}
}

func (p failingCandidate) StartServer(ctx context.Context, options transport.ServerOptions) (transport.ServerRuntime, error) {
	runtime, err := p.Provider.StartServer(ctx, options)
	return failingCandidateRuntime{runtime, p.attempts}, err
}

func (r failingCandidateRuntime) Initiate(context.Context, transport.Signaler) (transport.FrameConn, error) {
	select {
	case r.attempts <- struct{}{}:
	default:
	}
	return nil, errors.New("candidate unavailable")
}

func TestChannelPriorityAndFailedCandidatePreserveRPC(t *testing.T) {
	for _, higher := range []bool{false, true} {
		t.Run(map[bool]string{false: "already-highest", true: "failed-candidate"}[higher], func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			pub, priv, _ := ed25519.GenerateKey(rand.Reader)
			x := wstransport.New(wstransport.Config{})
			host := httptest.NewServer(x.Handle())
			defer host.Close()
			ice := quic.Config{ID: "ice", Mode: quic.ICE, BindIP: "127.0.0.1", IncludeLoopback: true}
			attempts := make(chan struct{}, 1)
			priority := 0
			if higher {
				priority = 2
			}
			server, _ := New(unavailableStorage{}, seagull.NewServer(seagull.ServerConfig{Providers: []transport.Provider{x, failingCandidate{quic.New(ice), attempts}}, SignPriv: priv, KeyID: "fixture", Priorities: map[string]int{"ws": 1, "ice": priority}}))
			defer server.Close()
			registry := rpc.NewRegistry()
			rpc.Bind(registry, "ChannelEchoService.Echo", (&ChannelEchoService{}).Echo)
			seen := make(chan *Session, 1)
			if err := server.Start(ctx, Config{Registry: registry, Authorize: func(context.Context, []byte) (Authorization, error) { return Authorization{}, nil }, OnSession: func(s *Session) { seen <- s }}); err != nil {
				t.Fatal(err)
			}
			client, _ := rpcclient.New(seagull.NewClient(seagull.ClientConfig{SignPub: pub, KeyID: "fixture", Providers: []transport.Provider{wstransport.New(wstransport.Config{URL: "ws" + strings.TrimPrefix(host.URL, "http")}), quic.New(ice)}}))
			defer client.Close()
			if err := client.Start(ctx, rpcclient.Config{}); err != nil {
				t.Fatal(err)
			}
			session := <-seen
			if higher {
				select {
				case <-attempts:
				case <-ctx.Done():
					t.Fatal("server did not initiate candidate")
				}
			} else {
				select {
				case <-attempts:
					t.Fatal("highest priority caused unnecessary connection")
				case <-time.After(100 * time.Millisecond):
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
			}
			var reply ChannelEchoReply
			if err := client.Call(ctx, "ChannelEchoService.Echo", &ChannelEchoArgs{Value: "uninterrupted"}, &reply); err != nil {
				t.Fatal(err)
			}
			if reply.Value != "uninterrupted" || client.Session().Stats().Transport != "ws" || client.Session().ID() != session.ID() {
				t.Fatal("candidate failure changed session or active route")
			}
		})
	}
}

func TestChannelFallbackPreservesSessionAndResumesUpload(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
	defer cancel()
	pub, priv, _ := ed25519.GenerateKey(rand.Reader)
	x := wstransport.New(wstransport.Config{})
	host := httptest.NewServer(x.Handle())
	defer host.Close()
	ice := quic.Config{ID: "ice", Mode: quic.ICE, BindIP: "127.0.0.1", IncludeLoopback: true}
	gate := make(chan struct{})
	storage := &diskStorage{root: t.TempDir()}
	server, _ := New(storage, seagull.NewServer(seagull.ServerConfig{Providers: []transport.Provider{x, gatedProvider{quic.New(ice), gate}}, SignPriv: priv, KeyID: "fixture", Priorities: map[string]int{"ws": 1, "ice": 2}}))
	defer server.Close()
	registry := rpc.NewRegistry()
	hang := &SessionDrainService{Started: make(chan struct{}), Release: make(chan struct{})}
	defer close(hang.Release)
	rpc.Bind(registry, "SessionDrainService.Hang", (hang).Hang)
	rpc.Bind(registry, "SessionDrainService.Fast", (hang).Fast)
	seen := make(chan *Session, 1)
	if err := server.Start(ctx, Config{Registry: registry, Authorize: func(context.Context, []byte) (Authorization, error) { return Authorization{}, nil }, OnSession: func(s *Session) { seen <- s }}); err != nil {
		t.Fatal(err)
	}
	client, _ := rpcclient.New(seagull.NewClient(seagull.ClientConfig{SignPub: pub, KeyID: "fixture", Providers: []transport.Provider{wstransport.New(wstransport.Config{URL: "ws" + strings.TrimPrefix(host.URL, "http")}), quic.New(ice)}}))
	defer client.Close()
	if err := client.Start(ctx, rpcclient.Config{}); err != nil {
		t.Fatal(err)
	}
	ss := <-seen
	original := client.Session()
	go func() {
		var reply ChannelEchoReply
		_ = client.Call(ctx, "SessionDrainService.Hang", &ChannelEchoArgs{}, &reply)
	}()
	select {
	case <-hang.Started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	close(gate)
	for original.Stats().Transport != "ice" || ss.Stats().Transport != "ice" {
		select {
		case <-ctx.Done():
			t.Fatal("upgrade stalled")
		case <-time.After(time.Millisecond):
		}
	}
	data := bytes.Repeat([]byte("fallback"), 20000)
	dropped := false
	_, err := client.Upload(ctx, rpcclient.UploadOptions{Size: int64(len(data)), OnProgress: func(int64, int64) {
		if dropped {
			return
		}
		dropped = true

		channel, _ := sessionEngine(ss).Active()

		channel.Codec.Close()
		for original.Stats().Transport != "ws" || ss.Stats().Transport != "ws" {
			select {
			case <-ctx.Done():
				return
			case <-time.After(time.Millisecond):
			}
		}
	}}, bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	if client.Session() != original || original.ID() != ss.ID() {
		t.Fatal("fallback recreated session")
	}
	storage.mu.Lock()
	defer storage.mu.Unlock()
	if storage.committed != 1 || !bytes.Equal(storage.bytes, data) {
		t.Fatal("fallback corrupted upload")
	}
}
