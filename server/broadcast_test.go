package server

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/vmihailenco/msgpack/v5"

	"github.com/v-grabko1999/seagull-rpc/channel/seagull"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport/ws"
	rpcclient "github.com/v-grabko1999/seagull-rpc/client"
	"github.com/v-grabko1999/seagull-rpc/internal/compress"
	"github.com/v-grabko1999/seagull-rpc/rpc"
)

type countedNotification struct {
	encoded atomic.Int32
	value   string
}

func (v *countedNotification) MarshalMsgpack() ([]byte, error) {
	v.encoded.Add(1)
	return msgpack.Marshal(&ChannelEchoArgs{Value: v.value})
}

func TestBroadcastMixedChannelsSerializesOnceAndRespectsFilter(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	dict := compressionDictionary(t, 0)
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	provider := ws.New(ws.Config{})
	host := httptest.NewServer(provider.Handle())
	defer host.Close()
	s, err := New(unavailableStorage{}, seagull.NewServer(seagull.ServerConfig{Providers: []transport.Provider{provider}, SignPriv: priv, KeyID: "fixture"}), testCompression(dict))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	var subscribers rpc.Sessions
	ready := make(chan *Session, 1)
	if err := s.Start(ctx, Config{
		Registry:  rpc.NewRegistry(),
		Authorize: func(context.Context, []byte) (Authorization, error) { return Authorization{}, nil },
		OnSession: func(peer *Session) {
			subscribers.Track(peer.Endpoint())
			ready <- peer
		},
	}); err != nil {
		t.Fatal(err)
	}

	const method = "Inbox.Receive"
	modes := []rpc.CompressionMode{rpc.CompressionOff, rpc.CompressionZstd, rpc.CompressionDictionary, rpc.CompressionDictionary}
	inboxes := make([]chan string, len(modes))
	var excluded string
	for i, mode := range modes {
		inboxes[i] = make(chan string, 2)
		registry := rpc.NewRegistry()
		rpc.Bind(registry, method, func(_ rpc.Request, in *ChannelEchoArgs, _ *struct{}) error {
			inboxes[i] <- in.Value
			return nil
		})
		c, err := rpcclient.New(seagull.NewClient(seagull.ClientConfig{Providers: []transport.Provider{ws.New(ws.Config{URL: "ws" + strings.TrimPrefix(host.URL, "http")})}, SignPub: pub, KeyID: "fixture"}))
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
		if err := c.Start(ctx, rpcclient.Config{Registry: registry, Compression: mode}); err != nil {
			t.Fatal(err)
		}
		var peer *Session
		select {
		case peer = <-ready:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		if i == len(modes)-1 {
			excluded = peer.ID()
		}
		want := rpc.CompressionStat{Known: true, Enabled: mode != rpc.CompressionOff, Algorithm: string(mode)}
		if mode == rpc.CompressionDictionary {
			want.Algorithm = "zstd"
			want.DictionaryHash = compress.DictionaryHash(dict)
		}
		for peer.Endpoint().CompressionStats() != want || c.Session().Endpoint().CompressionStats() != want {
			select {
			case <-time.After(time.Millisecond):
			case <-ctx.Done():
				t.Fatalf("mode %s was not activated", mode)
			}
		}
	}

	private := &countedNotification{value: strings.Repeat("private", 512)}
	public := &countedNotification{value: strings.Repeat("shared", 512)}
	rejected := &countedNotification{value: "no matching session"}
	subscribers.Broadcast(func(*rpc.Session) bool { return false }, method, rejected)
	subscribers.BroadcastContext(ctx, func(s *rpc.Session) bool { return s.ID() != excluded }, method, private)
	subscribers.Broadcast(func(*rpc.Session) bool { return true }, method, public)
	for i, inbox := range inboxes {
		expected := []string{private.value, public.value}
		if i == len(inboxes)-1 {
			expected = expected[1:]
		}
		for _, want := range expected {
			select {
			case got := <-inbox:
				if got != want {
					t.Fatalf("invalid filter or delivery order for recipient %d", i)
				}
			case <-ctx.Done():
				t.Fatalf("recipient %d did not receive an event", i)
			}
		}
	}
	if private.encoded.Load() != 1 || public.encoded.Load() != 1 || rejected.encoded.Load() != 0 {
		t.Fatalf("encoding counts: %d, %d, %d", private.encoded.Load(), public.encoded.Load(), rejected.encoded.Load())
	}
}
