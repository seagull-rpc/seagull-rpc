package server

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	rpcclient "github.com/v-grabko1999/seagull-rpc/client"
	"github.com/v-grabko1999/seagull-rpc/internal/drivercontrol"
	"github.com/v-grabko1999/seagull-rpc/internal/seagull/wire"
	"github.com/v-grabko1999/seagull-rpc/protocol"
	rpc "github.com/v-grabko1999/seagull-rpc/rpc"
)

type slowBeginStorage struct {
	diskStorage
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (s *slowBeginStorage) Begin(ctx context.Context, meta protocol.UploadMeta) (PendingFile, error) {
	pending, err := s.diskStorage.Begin(ctx, meta)
	s.once.Do(func() {
		close(s.entered)
		select {
		case <-s.release:
		case <-ctx.Done():
		}
	})
	return pending, err
}

func TestUploadCanceledBeginReleasesQuota(t *testing.T) {
	for _, quic := range []bool{false, true} {
		t.Run(map[bool]string{false: "ws", true: "quic"}[quic], func(t *testing.T) {
			storage := &slowBeginStorage{diskStorage: diskStorage{root: t.TempDir()}, entered: make(chan struct{}), release: make(chan struct{})}
			ctx, client, server := uploadFixture(t, quic, storage, UploadConfig{})
			t.Cleanup(func() { close(storage.release) })
			uploadCtx, cancel := context.WithCancel(ctx)
			defer cancel()
			done := make(chan error, 1)
			go func() {
				_, err := client.Upload(uploadCtx, rpcclient.UploadOptions{Size: 3}, bytes.NewReader([]byte("abc")))
				done <- err
			}()
			select {
			case <-storage.entered:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			cancel()
			select {
			case err := <-done:
				if !errors.Is(err, context.Canceled) {
					t.Fatal(err)
				}
			case <-time.After(500 * time.Millisecond):
				t.Fatal("canceled Begin did not cancel the storage context")
			}
			server.mu.Lock()
			manager := server.sessions[client.Session().ID()].uploads
			server.mu.Unlock()
			files, err := os.ReadDir(storage.root)
			if err != nil || len(files) != 0 || manager.active.Load() != 0 {
				t.Fatalf("canceled Begin left a temporary file or reserved quota: files=%d active=%d error=%v", len(files), manager.active.Load(), err)
			}
			var reply ChannelEchoReply
			if err := client.Call(ctx, "ChannelEchoService.Echo", &ChannelEchoArgs{Value: "alive"}, &reply); err != nil {
				t.Fatal(err)
			}
			_, err = client.Upload(ctx, rpcclient.UploadOptions{Size: 3}, bytes.NewReader([]byte("abc")))
			if err != nil {
				t.Fatalf("canceled Begin retained quota on a healthy session: active=%d second upload=%v", manager.active.Load(), err)
			}
		})
	}
}

type abortFailureStorage struct{ diskStorage }

type abortFailurePending struct {
	PendingFile
	attempts int
}

func (s *abortFailureStorage) Begin(ctx context.Context, meta protocol.UploadMeta) (PendingFile, error) {
	p, err := s.diskStorage.Begin(ctx, meta)
	return &abortFailurePending{PendingFile: p}, err
}

func (p *abortFailurePending) Abort(ctx context.Context) error {
	p.attempts++
	if p.attempts == 1 {
		return errors.New("temporary storage cleanup error")
	}
	return p.PendingFile.Abort(ctx)
}

func TestUploadAbortRetriesFailedCleanup(t *testing.T) {
	storage := &abortFailureStorage{diskStorage: diskStorage{root: t.TempDir()}}
	ctx, client, server := uploadFixture(t, false, storage, UploadConfig{})
	server.mu.Lock()
	manager := server.sessions[client.Session().ID()].uploads
	server.mu.Unlock()
	channel, _ := activePeerChannel(client.Session(), ctx)
	digest := sha256.Sum256([]byte("abc"))
	var state protocol.UploadState
	if err := callControl(ctx, client, protocol.ControlFileBegin, &protocol.UploadBeginRequest{ID: "abort-retry", Meta: protocol.UploadMeta{Hash: contentID([]byte("abc")), Size: 3, SHA256: digest[:]}, ChannelID: channel}, &state); err != nil {
		t.Fatal(err)
	}
	var reply struct{}
	req := protocol.UploadRequest{ID: state.ID, Generation: state.Generation}
	if err := callControl(ctx, client, protocol.ControlFileAbort, &req, &reply); err == nil {
		t.Fatal("missing expected storage error")
	}
	if manager.active.Load() != 0 {
		t.Fatal("first Abort did not release quota")
	}
	second, err := manager.begin(&protocol.UploadBeginRequest{ID: "still-active", Meta: protocol.UploadMeta{Hash: contentID([]byte("abc")), Size: 3, SHA256: digest[:]}, ChannelID: channel})
	if err != nil {
		t.Fatal(err)
	}
	for attempt := 0; attempt < 2; attempt++ {
		if err := callControl(ctx, client, protocol.ControlFileAbort, &req, &reply); err != nil {
			t.Fatal(err)
		}
	}
	files, err := os.ReadDir(storage.root)
	if err != nil || len(files) != 1 || manager.active.Load() != 1 {
		t.Fatalf("repeated Abort left an old sink or changed another upload's quota: files=%d active=%d error=%v", len(files), manager.active.Load(), err)
	}
	_ = manager.abort(second.ID, second.Generation)
	if err := manager.abort(second.ID, second.Generation); err != nil {
		t.Fatal(err)
	}
}

func TestUploadAbortBeforeBeginPreventsLateAllocation(t *testing.T) {
	storage := &diskStorage{root: t.TempDir()}
	ctx, client, server := uploadFixture(t, false, storage, UploadConfig{})
	server.mu.Lock()
	manager := server.sessions[client.Session().ID()].uploads
	server.mu.Unlock()
	if err := manager.abort("canceled-before-dispatch", 1); err == nil {
		t.Fatal("unknown upload must return an error")
	}
	channel, _ := activePeerChannel(client.Session(), ctx)
	digest := sha256.Sum256([]byte("abc"))
	_, err := manager.begin(&protocol.UploadBeginRequest{ID: "canceled-before-dispatch", Meta: protocol.UploadMeta{Hash: contentID([]byte("abc")), Size: 3, SHA256: digest[:]}, ChannelID: channel})
	if err == nil {
		t.Fatal("late Begin recreated a canceled upload")
	}
	files, _ := os.ReadDir(storage.root)
	if len(files) != 0 || manager.active.Load() != 0 {
		t.Fatal("canceled Begin allocated storage or quota")
	}
}

func TestUploadResumeLostACKRetargetsSameResumeID(t *testing.T) {
	ctx, client, server := uploadFixture(t, false, &diskStorage{root: t.TempDir()}, UploadConfig{})
	server.mu.Lock()
	ss := server.sessions[client.Session().ID()]
	server.mu.Unlock()
	channel, _ := activePeerChannel(client.Session(), ctx)
	digest := sha256.Sum256([]byte("abcdef"))
	state, err := ss.uploads.begin(&protocol.UploadBeginRequest{ID: "lost-resume-ack", Meta: protocol.UploadMeta{Hash: contentID([]byte("abcdef")), Size: 6, SHA256: digest[:]}, ChannelID: channel})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ss.uploads.chunk(&protocol.UploadChunk{ID: state.ID, Generation: 1, Data: []byte("abc")}); err != nil {
		t.Fatal(err)
	}
	req := protocol.UploadResumeRequest{ID: state.ID, Generation: 1, ChannelID: channel, ResumeID: "lost-ack"}
	if _, err := ss.uploads.resume(&req); err != nil {
		t.Fatal(err)
	}
	next, _ := frameCodecPair(t)
	if err := sessionEngine(ss).Add("new", next, ""); err != nil {
		t.Fatal(err)
	}
	if err := sessionEngine(ss).Switch("new"); err != nil {
		t.Fatal(err)
	}
	req.ChannelID = "new"
	resumed, err := ss.uploads.resume(&req)
	if err != nil {
		t.Fatal(err)
	}
	if resumed.ChannelID != "new" || resumed.Generation != 3 || resumed.Offset != 3 {
		t.Fatalf("retry after lost ACK did not rebind the confirmed prefix: %+v", resumed)
	}
	duplicate, err := ss.uploads.resume(&req)
	if err != nil || duplicate.Generation != 3 {
		t.Fatalf("repeated Resume was not idempotent: %+v %v", duplicate, err)
	}
	if _, err := ss.uploads.chunk(&protocol.UploadChunk{ID: state.ID, Generation: 2, Offset: 3, Data: []byte("bad")}); err == nil {
		t.Fatal("previous writer remained active")
	}
	if _, err := ss.uploads.chunk(&protocol.UploadChunk{ID: state.ID, Generation: 3, Offset: 3, Data: []byte("def")}); err != nil {
		t.Fatal(err)
	}
	if _, err := ss.uploads.finish(&protocol.UploadRequest{ID: state.ID, Generation: 3}); err != nil {
		t.Fatal(err)
	}
}

func TestUploadAbortFailureCleanupOnSessionClose(t *testing.T) {
	storage := &abortFailureStorage{diskStorage: diskStorage{root: t.TempDir()}}
	ctx, client, server := uploadFixture(t, false, storage, UploadConfig{})
	server.mu.Lock()
	ss := server.sessions[client.Session().ID()]
	server.mu.Unlock()
	channel, _ := activePeerChannel(client.Session(), ctx)
	digest := sha256.Sum256([]byte("abc"))
	state, err := ss.uploads.begin(&protocol.UploadBeginRequest{ID: "close-retry", Meta: protocol.UploadMeta{Hash: contentID([]byte("abc")), Size: 3, SHA256: digest[:]}, ChannelID: channel})
	if err != nil {
		t.Fatal(err)
	}
	if err := ss.uploads.abort(state.ID, state.Generation); err == nil {
		t.Fatal("missing expected cleanup error")
	}
	if ss.uploads.active.Load() != 0 {
		t.Fatal("Abort did not release quota")
	}
	ss.Close()
	files, _ := os.ReadDir(storage.root)
	if len(files) != 0 || ss.uploads.active.Load() != 0 {
		t.Fatal("session close left a temporary file or changed quota twice")
	}
}

// lostResumeACKCodec delays only the first Resume reply so cleanup RPCs can proceed.
type lostResumeACKCodec struct {
	*wire.Channel
	paused  chan struct{}
	release chan struct{}
	held    atomic.Bool
}

func (c *lostResumeACKCodec) WriteMessage(message *rpc.Message) error {
	if state, ok := message.Result.(*protocol.UploadState); ok && state.Generation == 2 && c.held.CompareAndSwap(false, true) {
		close(c.paused)
		<-c.release
	}
	return c.Channel.WriteMessage(message)
}

func TestUploadCanceledResumeUsesConfirmedGenerationForCleanup(t *testing.T) {
	storage := &diskStorage{root: t.TempDir()}
	ctx, client, server := uploadFixture(t, false, storage, UploadConfig{ChunkSize: 3})
	cs := client.Session()
	server.mu.Lock()
	ss := server.sessions[cs.ID()]
	server.mu.Unlock()
	nextServer, nextClient := frameCodecPair(t)
	delayed := &lostResumeACKCodec{Channel: nextServer, paused: make(chan struct{}), release: make(chan struct{})}
	t.Cleanup(func() { close(delayed.release) })
	if err := sessionEngine(ss).Add("new", delayed, ""); err != nil {
		t.Fatal(err)
	}
	if err := sessionEngine(cs).Add("new", nextClient, ""); err != nil {
		t.Fatal(err)
	}
	uploadCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := client.Upload(uploadCtx, rpcclient.UploadOptions{Size: 6, OnProgress: func(confirmed, total int64) {
			if confirmed == 3 {
				if err := sessionEngine(ss).Switch("new"); err != nil {
					t.Error(err)
				}
				if err := sessionEngine(cs).Switch("new"); err != nil {
					t.Error(err)
				}
			}
		}}, bytes.NewReader([]byte("abcdef")))
		done <- err
	}()
	select {
	case <-delayed.paused:
	case <-ctx.Done():
		t.Fatal("Resume did not reach server confirmation")
	}
	// Write a new control after server-side decoding. The shared write token must be
	// available before cancellation.
	if err := cs.Endpoint().Controls(drivercontrol.Key{}).Send("_seagull.control.fixture.barrier", struct{}{}); err != nil {
		t.Fatal(err)
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("cleanup of canceled Resume did not complete")
	}
	files, err := os.ReadDir(storage.root)
	if err != nil || len(files) != 0 || ss.uploads.active.Load() != 0 {
		t.Fatalf("cancellation after lost Resume ACK left a temporary file or reserved quota: files=%d active=%d error=%v", len(files), ss.uploads.active.Load(), err)
	}
	var reply ChannelEchoReply
	if err := client.Call(ctx, "ChannelEchoService.Echo", &ChannelEchoArgs{Value: "alive-after-resume-cancel"}, &reply); err != nil {
		t.Fatal(err)
	}
}

func TestUploadCancellationRetriesTransientCleanup(t *testing.T) {
	for _, quic := range []bool{false, true} {
		t.Run(map[bool]string{false: "ws", true: "quic"}[quic], func(t *testing.T) {
			storage := &abortFailureStorage{diskStorage: diskStorage{root: t.TempDir()}}
			ctx, client, server := uploadFixture(t, quic, storage, UploadConfig{ChunkSize: 3})
			uploadCtx, cancel := context.WithCancel(ctx)
			defer cancel()
			_, err := client.Upload(uploadCtx, rpcclient.UploadOptions{Size: 6, OnProgress: func(int64, int64) { cancel() }}, bytes.NewReader([]byte("abcdef")))
			if !errors.Is(err, context.Canceled) {
				t.Fatal(err)
			}
			files, err := os.ReadDir(storage.root)
			if err != nil {
				t.Fatal(err)
			}
			if len(files) != 0 {
				t.Fatalf("temporary Abort error left %d temporary files after upload cleanup", len(files))
			}
			server.mu.Lock()
			manager := server.sessions[client.Session().ID()].uploads
			server.mu.Unlock()
			if manager.active.Load() != 0 {
				t.Fatal("repeated cleanup retained quota")
			}
			if _, err := client.Upload(ctx, rpcclient.UploadOptions{Size: 3}, bytes.NewReader([]byte("abc"))); err != nil {
				t.Fatal(err)
			}
		})
	}
}
