package server

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha1"
	"crypto/tls"
	"encoding/hex"
	"io"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/v-grabko1999/seagull-rpc/channel"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport/quic"
	wstransport "github.com/v-grabko1999/seagull-rpc/channel/seagull/transport/ws"
	rpcclient "github.com/v-grabko1999/seagull-rpc/client"
	"github.com/v-grabko1999/seagull-rpc/protocol"
	rpc "github.com/v-grabko1999/seagull-rpc/rpc"
)

type diskStorage struct {
	root      string
	mu        sync.Mutex
	committed int
	aborted   int
	bytes     []byte
}

type diskPending struct {
	storage *diskStorage
	file    *os.File
	once    sync.Once
}

func (s *diskStorage) Begin(ctx context.Context, meta protocol.UploadMeta) (PendingFile, error) {
	if SessionFromContext(ctx) == nil {
		return nil, context.Canceled
	}
	file, err := os.CreateTemp(s.root, "upload-")
	if err != nil {
		return nil, err
	}
	return &diskPending{storage: s, file: file}, nil
}

func (p *diskPending) Write(data []byte) (int, error) { return p.file.Write(data) }

func (p *diskPending) Commit(ctx context.Context) (protocol.StoredFile, error) {
	if err := ctx.Err(); err != nil {
		return protocol.StoredFile{}, err
	}
	if err := p.file.Close(); err != nil {
		return protocol.StoredFile{}, err
	}
	data, err := os.ReadFile(p.file.Name())
	if err != nil {
		return protocol.StoredFile{}, err
	}
	sum := sha1.Sum(data)
	hash := hex.EncodeToString(sum[:])
	if err := os.Rename(p.file.Name(), filepath.Join(p.storage.root, hash)); err != nil {
		return protocol.StoredFile{}, err
	}
	p.storage.mu.Lock()
	p.storage.committed++
	p.storage.bytes = data
	p.storage.mu.Unlock()
	return protocol.StoredFile{Hash: hash}, nil
}

func (p *diskPending) Abort(context.Context) error {
	p.once.Do(func() {
		p.file.Close()
		os.Remove(p.file.Name())
		p.storage.mu.Lock()
		p.storage.aborted++
		p.storage.mu.Unlock()
	})
	return nil
}

func uploadFixture(t *testing.T, useQUIC bool, storage FileStorage, uploadConfig UploadConfig) (context.Context, *rpcclient.Client, *Server) {
	return uploadFixturePermission(t, useQUIC, storage, uploadConfig, nil)
}

func uploadFixturePermission(t *testing.T, useQUIC bool, storage FileStorage, uploadConfig UploadConfig, permission *rpc.Permission, compression ...compressionFixtureConfig) (context.Context, *rpcclient.Client, *Server) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	t.Cleanup(cancel)
	pub, priv, _ := ed25519.GenerateKey(rand.Reader)
	ready := make(chan struct{}, 1)
	registry := rpc.NewRegistry()
	rpc.Bind(registry, "ChannelEchoService.Echo", (&ChannelEchoService{}).Echo)
	serverConfig := Config{Registry: registry, Upload: uploadConfig, OnSession: func(*Session) { ready <- struct{}{} }, Authorize: func(context.Context, []byte) (Authorization, error) {
		return Authorization{Permission: permission}, nil
	}}
	var policy compressionFixtureConfig
	if len(compression) > 0 {
		policy = compression[0]
	}
	var server *Server
	var client *rpcclient.Client
	var err error
	if useQUIC {
		provider := quic.New(quic.Config{ID: "quic", Mode: quic.Direct, ListenAddr: "127.0.0.1:0"})
		server, err = New(storage, seagull.NewServer(seagull.ServerConfig{Providers: []transport.Provider{provider}, SignPriv: priv, KeyID: "fixture"}), policy.server)
		if err != nil {
			t.Fatal(err)
		}
		if err := server.Start(ctx, serverConfig); err != nil {
			t.Fatal(err)
		}
		client, err = rpcclient.New(seagull.NewClient(seagull.ClientConfig{SignPub: pub, KeyID: "fixture", Providers: []transport.Provider{quic.New(quic.Config{ID: "quic", Mode: quic.Direct, ServerAddr: provider.Addr(), TLS: &tls.Config{MinVersion: tls.VersionTLS13, InsecureSkipVerify: true, VerifyPeerCertificate: quic.VerifyCertificateFingerprint(provider.Fingerprint())}})}}))
	} else {
		provider := wstransport.New(wstransport.Config{})
		host := httptest.NewServer(provider.Handle())
		t.Cleanup(host.Close)
		server, err = New(storage, seagull.NewServer(seagull.ServerConfig{Providers: []transport.Provider{provider}, SignPriv: priv, KeyID: "fixture"}), policy.server)
		if err != nil {
			t.Fatal(err)
		}
		if err := server.Start(ctx, serverConfig); err != nil {
			t.Fatal(err)
		}
		client, err = rpcclient.New(seagull.NewClient(seagull.ClientConfig{URL: "ws" + strings.TrimPrefix(host.URL, "http"), Upgrade: "ws", SignPub: pub, KeyID: "fixture"}))
	}
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { client.Close(); server.Close() })
	if err := client.Start(ctx, rpcclient.Config{Compression: policy.client, DictionaryStore: policy.store}); err != nil {
		t.Fatal(err)
	}
	// The bootstrap ACK precedes server registration. The fixture waits for both sides.
	select {
	case <-ready:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	return ctx, client, server
}

func TestChannelUploadDoesNotBlockRPC(t *testing.T) {
	for _, useQUIC := range []bool{false, true} {
		t.Run(map[bool]string{false: "ws", true: "quic"}[useQUIC], func(t *testing.T) {
			storage := &diskStorage{root: t.TempDir()}
			ctx, client, _ := uploadFixture(t, useQUIC, storage, UploadConfig{})
			data := bytes.Repeat([]byte("bounded-upload"), 20000)
			previous := int64(0)
			progress := 0
			result, err := client.Upload(ctx, rpcclient.UploadOptions{Destination: "documents", Size: int64(len(data)), OnProgress: func(confirmed, total int64) {
				if confirmed < previous || confirmed > total || total != int64(len(data)) {
					t.Error("incorrect progress")
				}
				previous = confirmed
				progress++
				var reply ChannelEchoReply
				if err := client.Call(ctx, "ChannelEchoService.Echo", &ChannelEchoArgs{Value: "during-upload"}, &reply); err != nil || reply.Value != "during-upload" {
					t.Errorf("RPC blocked by upload: %v", err)
				}
			}}, bytes.NewReader(data))
			if err != nil {
				t.Fatal(err)
			}
			expected := sha1.Sum(data)
			if result.Hash != hex.EncodeToString(expected[:]) {
				t.Fatal("storage identity changed")
			}
			storage.mu.Lock()
			defer storage.mu.Unlock()
			if storage.committed != 1 || !bytes.Equal(storage.bytes, data) || progress < 2 {
				t.Fatalf("upload incomplete: commits=%d progress=%d", storage.committed, progress)
			}
		})
	}
}

func TestChannelUploadRejectsSizeBeforeStorage(t *testing.T) {
	storage := &diskStorage{root: t.TempDir()}
	ctx, client, _ := uploadFixture(t, false, storage, UploadConfig{MaxFileSize: 4})
	if _, err := client.Upload(ctx, rpcclient.UploadOptions{Size: 5}, bytes.NewReader([]byte("12345"))); err == nil {
		t.Fatal("oversized upload accepted")
	}
	files, _ := os.ReadDir(storage.root)
	if len(files) != 0 {
		t.Fatal("oversized upload allocated storage")
	}
}

func TestChannelUploadSourceMustMatchDeclaredSize(t *testing.T) {
	storage := &diskStorage{root: t.TempDir()}
	ctx, client, _ := uploadFixture(t, false, storage, UploadConfig{})
	if _, err := client.Upload(ctx, rpcclient.UploadOptions{Size: 7}, bytes.NewReader([]byte("short"))); err == nil {
		t.Fatal("truncated source accepted")
	}
	storage.mu.Lock()
	defer storage.mu.Unlock()
	if storage.committed != 0 {
		t.Fatal("partial file published")
	}
}

var _ io.Writer = (*diskPending)(nil)

type compressionFixtureConfig struct {
	server rpc.Compression
	client rpc.CompressionMode
	store  channel.DictionaryStore
}
