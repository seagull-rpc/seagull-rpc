package server

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/binary"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/v-grabko1999/seagull-rpc/channel"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport/ws"
	rpcclient "github.com/v-grabko1999/seagull-rpc/client"
	"github.com/v-grabko1999/seagull-rpc/internal/compress"
	"github.com/v-grabko1999/seagull-rpc/internal/seagull/wire"
	"github.com/v-grabko1999/seagull-rpc/protocol"
	rpc "github.com/v-grabko1999/seagull-rpc/rpc"
)

type dictionaryStore struct {
	mu      sync.Mutex
	data    []byte
	loading chan struct{}
	release chan struct{}
	saved   chan []byte
}

func (s *dictionaryStore) Load(ctx context.Context, hash string) ([]byte, error) {
	if s.loading != nil {
		select {
		case s.loading <- struct{}{}:
		default:
		}
		select {
		case <-s.release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]byte(nil), s.data...), nil
}

func (s *dictionaryStore) Save(ctx context.Context, hash string, data []byte) error {
	s.mu.Lock()
	s.data = append([]byte(nil), data...)
	s.mu.Unlock()
	if s.saved != nil {
		select {
		case s.saved <- append([]byte(nil), data...):
		default:
		}
	}
	return ctx.Err()
}

func TestChannelDictionaryStoreDoesNotBlockRPC(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	dictionary := compressionDictionary(t, 0)
	pub, priv, _ := ed25519.GenerateKey(rand.Reader)
	provider := ws.New(ws.Config{})
	host := httptest.NewServer(provider.Handle())
	defer host.Close()
	server, err := New(unavailableStorage{}, seagull.NewServer(seagull.ServerConfig{Providers: []transport.Provider{provider}, SignPriv: priv, KeyID: "fixture"}), testCompression(dictionary))
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	registry := rpc.NewRegistry()
	rpc.Bind(registry, "ChannelEchoService.Echo", (&ChannelEchoService{}).Echo)
	config := Config{Registry: registry, Authorize: func(context.Context, []byte) (Authorization, error) { return Authorization{}, nil }}
	if err := server.Start(ctx, config); err != nil {
		t.Fatal(err)
	}
	store := &dictionaryStore{loading: make(chan struct{}, 1), release: make(chan struct{}), saved: make(chan []byte, 1)}
	client, err := rpcclient.New(seagull.NewClient(seagull.ClientConfig{URL: "ws" + strings.TrimPrefix(host.URL, "http"), Upgrade: "ws", SignPub: pub, KeyID: "fixture"}))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	if err := client.Start(ctx, rpcclient.Config{DictionaryStore: store}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-store.loading:
	case <-ctx.Done():
		t.Fatal("background store read did not start")
	}
	var reply ChannelEchoReply
	if err := client.Call(ctx, "ChannelEchoService.Echo", &ChannelEchoArgs{Value: "during download"}, &reply); err != nil || reply.Value != "during download" {
		t.Fatalf("store blocked RPC: %v", err)
	}
	active, _ := sessionEngine(client.Session()).Active()
	codec := active.Codec.(*wire.Channel)
	if codec.DictionaryHash() != "" {
		t.Fatal("dictionary enabled before receipt")
	}
	close(store.release)
	select {
	case saved := <-store.saved:
		if !bytes.Equal(saved, dictionary) {
			t.Fatal("store received different bytes")
		}
	case <-ctx.Done():
		t.Fatal("dictionary was not saved")
	}
	for codec.DictionaryHash() != compress.DictionaryHash(dictionary) {
		select {
		case <-time.After(time.Millisecond):
		case <-ctx.Done():
			t.Fatal("dictionary was not enabled")
		}
	}
	value := strings.Repeat("background dictionary ", 1000)
	if err := client.Call(ctx, "ChannelEchoService.Echo", &ChannelEchoArgs{Value: value}, &reply); err != nil || reply.Value != value {
		t.Fatalf("RPC with dictionary: %v", err)
	}
}

func compressionDictionary(t *testing.T, id uint32) []byte {
	t.Helper()
	dict, err := os.ReadFile("../protocol/testdata/v5/seagull.dict")
	if err != nil {
		t.Fatal(err)
	}
	if id != 0 {
		binary.LittleEndian.PutUint32(dict[4:8], id)
	}
	return dict
}

func TestServerConstructorCopiesAndValidatesSingleDictionary(t *testing.T) {
	dictionary := compressionDictionary(t, 0)
	hash := compress.DictionaryHash(dictionary)
	peer, err := New(unavailableStorage{}, seagull.NewServer(seagull.ServerConfig{}), testCompression(dictionary))
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	clear(dictionary)
	if compress.DictionaryHash(peer.settings.Dictionary) != hash {
		t.Fatal("constructor did not copy the dictionary")
	}
	for _, invalid := range [][]byte{[]byte("invalid"), make([]byte, protocol.DictionaryLimit+1)} {
		if _, err := New(unavailableStorage{}, seagull.NewServer(seagull.ServerConfig{}), testCompression(invalid)); err == nil {
			t.Fatal("constructor accepted an invalid dictionary")
		}
	}
	if _, err := New(unavailableStorage{}, seagull.NewServer(seagull.ServerConfig{}), testCompression(compressionDictionary(t, 0)), testCompression(compressionDictionary(t, 9981))); err == nil {
		t.Fatal("constructor accepted two dictionaries")
	}
}

func TestChannelDistributesDictionaryFromServer(t *testing.T) {
	first, unknown := compressionDictionary(t, 0), compressionDictionary(t, 9982)
	sameID := compressionDictionary(t, 0)
	sameID[len(sameID)-1] ^= 1
	for _, quic := range []bool{false, true} {
		for _, tc := range []struct {
			name       string
			dictionary []byte
			store      channel.DictionaryStore
			selected   string
		}{
			{"default", nil, nil, ""},
			{"without-store", first, nil, compress.DictionaryHash(first)},
			{"server-absent", nil, &dictionaryStore{}, ""},
			{"missing", first, &dictionaryStore{}, compress.DictionaryHash(first)},
			{"stale", first, &dictionaryStore{data: unknown}, compress.DictionaryHash(first)},
			{"cached", first, &dictionaryStore{data: first}, compress.DictionaryHash(first)},
			{"same-zstd-id", first, &dictionaryStore{data: sameID}, compress.DictionaryHash(first)},
		} {
			name := "ws/" + tc.name
			if quic {
				name = "quic/" + tc.name
			}
			t.Run(name, func(t *testing.T) {
				storage := &diskStorage{root: t.TempDir()}
				ctx, client, _ := uploadFixturePermission(t, quic, storage, UploadConfig{}, nil, compressionFixtureConfig{server: testCompression(tc.dictionary), store: tc.store})
				active, _ := sessionEngine(client.Session()).Active()
				for tc.selected != "" && active.Codec.(*wire.Channel).DictionaryHash() != tc.selected {
					select {
					case <-time.After(time.Millisecond):
					case <-ctx.Done():
						t.Fatal("background dictionary was not enabled")
					}
				}
				if got := active.Codec.(*wire.Channel).DictionaryHash(); got != tc.selected {
					t.Fatalf("negotiated hash=%q, want %q", got, tc.selected)
				}
				value := bytes.Repeat([]byte("RPC with dictionary "), 512)
				var reply ChannelEchoReply
				if err := client.Call(ctx, "ChannelEchoService.Echo", &ChannelEchoArgs{Value: string(value)}, &reply); err != nil || reply.Value != string(value) {
					t.Fatalf("compressed RPC round trip: %v", err)
				}
				if _, err := client.Upload(ctx, rpcclient.UploadOptions{Size: int64(len(value))}, bytes.NewReader(value)); err != nil {
					t.Fatal(err)
				}
				storage.mu.Lock()
				defer storage.mu.Unlock()
				if !bytes.Equal(storage.bytes, value) || storage.committed != 1 {
					t.Fatal("compressed upload changed bytes or broke atomic publication")
				}
			})
		}
	}
}

func testCompression(dict []byte) rpc.Compression {
	if len(dict) == 0 {
		return rpc.Compression{}
	}
	return rpc.Compression{Mode: rpc.CompressionDictionary, Dictionary: dict}
}

func TestSessionNegotiatesCompressionAndAppliesItToUploads(t *testing.T) {
	dict := compressionDictionary(t, 0)
	off := rpc.Compression{Mode: rpc.CompressionOff}
	withDict := testCompression(dict)
	plain := rpc.Compression{Mode: rpc.CompressionZstd}
	for _, tc := range []struct {
		name   string
		server rpc.Compression
		client rpc.CompressionMode
		want   rpc.CompressionMode
	}{
		{"default", rpc.Compression{}, "", rpc.CompressionZstd},
		{"server-off", off, "", rpc.CompressionOff},
		{"server-off-client-dictionary", off, rpc.CompressionDictionary, rpc.CompressionOff},
		{"client-off", withDict, rpc.CompressionOff, rpc.CompressionOff},
		{"client-zstd", withDict, rpc.CompressionZstd, rpc.CompressionZstd},
		{"server-zstd", plain, rpc.CompressionDictionary, rpc.CompressionZstd},
	} {
		for _, quic := range []bool{false, true} {
			name := "ws/" + tc.name
			if quic {
				name = "quic/" + tc.name
			}
			t.Run(name, func(t *testing.T) {
				store := &dictionaryStore{loading: make(chan struct{}, 1), release: make(chan struct{})}
				storage := &diskStorage{root: t.TempDir()}
				ctx, c, s := uploadFixturePermission(t, quic, storage, UploadConfig{}, nil, compressionFixtureConfig{server: tc.server, client: tc.client, store: store})
				want := rpc.CompressionStat{Known: true, Enabled: tc.want != rpc.CompressionOff, Algorithm: string(tc.want)}
				if got := c.Session().Endpoint().CompressionStats(); got != want {
					t.Fatalf("client: %+v, want %+v", got, want)
				}
				s.mu.Lock()
				peer := s.sessions[c.Session().ID()]
				s.mu.Unlock()
				if peer == nil || peer.Endpoint().CompressionStats() != want {
					t.Fatalf("server mode does not match %q", tc.want)
				}
				data := bytes.Repeat([]byte("mode check "), 4096)
				var reply ChannelEchoReply
				if err := c.Call(ctx, "ChannelEchoService.Echo", &ChannelEchoArgs{Value: string(data)}, &reply); err != nil || reply.Value != string(data) {
					t.Fatalf("echo %v", err)
				}
				if _, err := c.Upload(ctx, rpcclient.UploadOptions{Size: int64(len(data))}, bytes.NewReader(data)); err != nil {
					t.Fatal(err)
				}
				storage.mu.Lock()
				defer storage.mu.Unlock()
				if storage.committed != 1 || !bytes.Equal(storage.bytes, data) {
					t.Fatal("changed upload")
				}
				if len(store.loading) != 0 {
					t.Fatal("dictionary store touched despite negotiation")
				}
			})
		}
	}
}
