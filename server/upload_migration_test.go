package server

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/v-grabko1999/seagull-rpc/channel/seagull"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport/quic"
	wstransport "github.com/v-grabko1999/seagull-rpc/channel/seagull/transport/ws"
	rpcclient "github.com/v-grabko1999/seagull-rpc/client"
	"github.com/v-grabko1999/seagull-rpc/protocol"
)

type gatedProvider struct {
	transport.Provider
	gate <-chan struct{}
}

type delayedACKStorage struct {
	diskStorage
	written chan struct{}
	release chan struct{}
	once    sync.Once
}

type delayedACKPending struct {
	PendingFile
	owner *delayedACKStorage
	ctx   context.Context
}

func (s *delayedACKStorage) Begin(ctx context.Context, meta protocol.UploadMeta) (PendingFile, error) {
	pending, err := s.diskStorage.Begin(ctx, meta)
	return &delayedACKPending{pending, s, ctx}, err
}

func (p *delayedACKPending) Write(data []byte) (int, error) {
	n, err := p.PendingFile.Write(data)
	if err != nil {
		return n, err
	}
	p.owner.once.Do(func() {
		close(p.owner.written)
		select {
		case <-p.owner.release:
		case <-p.ctx.Done():
		}
	})
	if err := p.ctx.Err(); err != nil {
		return n, err
	}
	return n, nil
}

func TestChannelUploadRecoversRealLostWSAcknowledgment(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	pub, priv, _ := ed25519.GenerateKey(rand.Reader)
	x := wstransport.New(wstransport.Config{})
	host := httptest.NewServer(x.Handle())
	defer host.Close()
	storage := &delayedACKStorage{diskStorage: diskStorage{root: t.TempDir()}, written: make(chan struct{}), release: make(chan struct{})}
	gate := make(chan struct{})
	ice := quic.Config{ID: "ice", Mode: quic.ICE, BindIP: "127.0.0.1", IncludeLoopback: true}
	server, _ := New(storage, seagull.NewServer(seagull.ServerConfig{Providers: []transport.Provider{x, gatedProvider{quic.New(ice), gate}}, SignPriv: priv, KeyID: "fixture", Priorities: map[string]int{"ws": 1, "ice": 2}}))
	defer server.Close()
	seen := make(chan *Session, 1)
	if err := server.Start(ctx, Config{Authorize: func(context.Context, []byte) (Authorization, error) { return Authorization{}, nil }, OnSession: func(s *Session) { seen <- s }}); err != nil {
		t.Fatal(err)
	}
	client, _ := rpcclient.New(seagull.NewClient(seagull.ClientConfig{SignPub: pub, KeyID: "fixture", Providers: []transport.Provider{wstransport.New(wstransport.Config{URL: "ws" + strings.TrimPrefix(host.URL, "http")}), quic.New(ice)}}))
	defer client.Close()
	if err := client.Start(ctx, rpcclient.Config{}); err != nil {
		t.Fatal(err)
	}
	ss := <-seen

	old, _ := sessionEngine(ss).Active()

	data := bytes.Repeat([]byte("lost-ack"), 20000)
	done := make(chan error, 1)
	go func() {
		_, err := client.Upload(ctx, rpcclient.UploadOptions{Size: int64(len(data))}, bytes.NewReader(data))
		done <- err
	}()
	select {
	case <-storage.written:
	case <-ctx.Done():
		t.Fatal("initial chunk was not written")
	}
	close(gate)
	for ss.Stats().Transport != "ice" || client.Session().Stats().Transport != "ice" {
		select {
		case <-ctx.Done():
			t.Fatal("migration stalled with unacknowledged chunk")
		case <-time.After(time.Millisecond):
		}
	}
	old.Codec.Close()
	close(storage.release)
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("lost ACK did not resume")
	}
	storage.mu.Lock()
	defer storage.mu.Unlock()
	if storage.committed != 1 || !bytes.Equal(storage.bytes, data) {
		t.Fatal("lost ACK duplicated, truncated or corrupted file")
	}
	if client.Session().ID() != ss.ID() {
		t.Fatal("lost ACK replaced logical session")
	}
}

type gatedRuntime struct {
	transport.ServerRuntime
	gate <-chan struct{}
}

func (p gatedProvider) StartServer(ctx context.Context, options transport.ServerOptions) (transport.ServerRuntime, error) {
	r, err := p.Provider.StartServer(ctx, options)
	return gatedRuntime{r, p.gate}, err
}

func (r gatedRuntime) Initiate(ctx context.Context, signal transport.Signaler) (transport.FrameConn, error) {
	select {
	case <-r.gate:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	return r.ServerRuntime.(transport.ServerInitiator).Initiate(ctx, signal)
}

func TestChannelUploadResumesWSIntoQUIC(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	pub, priv, _ := ed25519.GenerateKey(rand.Reader)
	ws := wstransport.New(wstransport.Config{})
	host := httptest.NewServer(ws.Handle())
	defer host.Close()
	storage := &diskStorage{root: t.TempDir()}
	gate := make(chan struct{})
	ice := quic.Config{ID: "ice", Mode: quic.ICE, BindIP: "127.0.0.1", IncludeLoopback: true}
	server, _ := New(storage, seagull.NewServer(seagull.ServerConfig{Providers: []transport.Provider{ws, gatedProvider{quic.New(ice), gate}}, SignPriv: priv, KeyID: "fixture", Priorities: map[string]int{"ws": 1, "ice": 2}}))
	defer server.Close()
	seen := make(chan *Session, 1)
	if err := server.Start(ctx, Config{Authorize: func(context.Context, []byte) (Authorization, error) { return Authorization{}, nil }, OnSession: func(s *Session) { seen <- s }}); err != nil {
		t.Fatal(err)
	}
	client, _ := rpcclient.New(seagull.NewClient(seagull.ClientConfig{SignPub: pub, KeyID: "fixture", Providers: []transport.Provider{wstransport.New(wstransport.Config{URL: "ws" + strings.TrimPrefix(host.URL, "http")}), quic.New(ice)}}))
	defer client.Close()
	if err := client.Start(ctx, rpcclient.Config{}); err != nil {
		t.Fatal(err)
	}
	var session *Session
	select {
	case session = <-seen:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	data := bytes.Repeat([]byte("migrate-file"), 25000)
	released := false
	_, err := client.Upload(ctx, rpcclient.UploadOptions{Size: int64(len(data)), OnProgress: func(confirmed, total int64) {
		if !released {
			released = true
			close(gate)
			for session.Stats().Transport != "ice" || client.Session().Stats().Transport != "ice" {
				select {
				case <-ctx.Done():
					t.Error("migration stalled")
					return
				case <-time.After(time.Millisecond):
				}
			}
		}
	}}, bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	storage.mu.Lock()
	defer storage.mu.Unlock()
	if storage.committed != 1 || !bytes.Equal(storage.bytes, data) {
		t.Fatal("migration corrupted or duplicated file")
	}
	session.uploads.mu.Lock()
	defer session.uploads.mu.Unlock()
	for _, transfer := range session.uploads.transfers {
		transfer.mu.Lock()
		generation, channel := transfer.generation, transfer.channelID
		transfer.mu.Unlock()

		active := activeChannelID(session)

		if generation < 2 || channel != active {
			t.Fatalf("upload did not migrate: generation=%d channel=%s active=%s", generation, channel, active)
		}
	}
}

func TestUploadResumeRejectsOldWritesAndUsesConfirmedOffset(t *testing.T) {
	storage := &diskStorage{root: t.TempDir()}
	ctx, client, server := uploadFixture(t, false, storage, UploadConfig{})
	id := "resume-fixture"
	digest := sha256.Sum256([]byte("abcdef"))
	session := client.Session()

	channelID := activeChannelID(session)

	var state protocol.UploadState
	if err := callControl(ctx, client, protocol.ControlFileBegin, &protocol.UploadBeginRequest{ID: id, Meta: protocol.UploadMeta{Hash: contentID([]byte("abcdef")), Size: 6, SHA256: digest[:]}, ChannelID: channelID}, &state); err != nil {
		t.Fatal(err)
	}
	// The receiver retains its confirmed offset even if the ACK is lost.
	if err := callControl(ctx, client, protocol.ControlFileChunk, &protocol.UploadChunk{ID: id, Generation: 1, Offset: 0, Data: []byte("abc")}, &state); err != nil {
		t.Fatal(err)
	}
	if err := callControl(ctx, client, protocol.ControlFileResume, &protocol.UploadResumeRequest{ID: id, ChannelID: channelID, Generation: 1, ResumeID: "move-1"}, &state); err != nil {
		t.Fatal(err)
	}
	if state.Offset != 3 || state.Generation != 2 {
		t.Fatalf("wrong resume boundary: %+v", state)
	}
	if err := callControl(ctx, client, protocol.ControlFileChunk, &protocol.UploadChunk{ID: id, Generation: 1, Offset: 3, Data: []byte("bad")}, &state); err == nil {
		t.Fatal("old writer still accepted")
	}
	if err := callControl(ctx, client, protocol.ControlFileResume, &protocol.UploadResumeRequest{ID: id, ChannelID: channelID, Generation: 1, ResumeID: "move-1"}, &state); err != nil {
		t.Fatal(err)
	}
	if state.Generation != 2 || state.Offset != 3 {
		t.Fatal("duplicate Resume changed generation")
	}
	var aborted struct{}
	if err := callControl(ctx, client, protocol.ControlFileAbort, &protocol.UploadRequest{ID: id, Generation: 1}, &aborted); err == nil {
		t.Fatal("old generation aborted resumed upload")
	}
	if err := callControl(ctx, client, protocol.ControlFileChunk, &protocol.UploadChunk{ID: id, Generation: 2, Offset: 3, Data: []byte("def")}, &state); err != nil {
		t.Fatal(err)
	}
	var file protocol.StoredFile
	request := protocol.UploadRequest{ID: id, Generation: 2}
	if err := callControl(ctx, client, protocol.ControlFileFinish, &request, &file); err != nil {
		t.Fatal(err)
	}
	if err := callControl(ctx, client, protocol.ControlFileFinish, &request, &file); err != nil {
		t.Fatal(err)
	}
	storage.mu.Lock()
	defer storage.mu.Unlock()
	if storage.committed != 1 || string(storage.bytes) != "abcdef" {
		t.Fatal("duplicate publication or content")
	}
	_ = server
}
