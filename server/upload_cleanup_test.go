package server

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"math"
	"os"
	"testing"
	"time"

	rpcclient "github.com/v-grabko1999/seagull-rpc/client"
	"github.com/v-grabko1999/seagull-rpc/protocol"
	rpc "github.com/v-grabko1999/seagull-rpc/rpc"
)

type blockedStorage struct {
	diskStorage
	entered chan struct{}
	abort   chan struct{}
}

type blockedPending struct {
	PendingFile
	ctx   context.Context
	owner *blockedStorage
}

func (s *blockedStorage) Begin(ctx context.Context, meta protocol.UploadMeta) (PendingFile, error) {
	p, err := s.diskStorage.Begin(ctx, meta)
	return &blockedPending{PendingFile: p, ctx: ctx, owner: s}, err
}

func (p *blockedPending) Write([]byte) (int, error) {
	close(p.owner.entered)
	<-p.ctx.Done()
	return 0, p.ctx.Err()
}

func (p *blockedPending) Abort(ctx context.Context) error {
	err := p.PendingFile.Abort(ctx)
	close(p.owner.abort)
	return err
}

func TestUploadCancellationInterruptsStorageAndQUICRead(t *testing.T) {
	for _, quic := range []bool{false, true} {
		t.Run(map[bool]string{false: "ws", true: "quic"}[quic], func(t *testing.T) {
			storage := &blockedStorage{diskStorage: diskStorage{root: t.TempDir()}, entered: make(chan struct{}), abort: make(chan struct{})}
			ctx, client, _ := uploadFixture(t, quic, storage, UploadConfig{})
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
				t.Fatal("storage did not start")
			}
			cancel()
			select {
			case err := <-done:
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("cancellation: %v", err)
				}
			case <-time.After(500 * time.Millisecond):
				t.Fatal("upload cancellation blocked")
			}
			select {
			case <-storage.abort:
			case <-time.After(500 * time.Millisecond):
				t.Fatal("temporary storage not aborted")
			}
			var reply ChannelEchoReply
			if err := client.Call(ctx, "ChannelEchoService.Echo", &ChannelEchoArgs{Value: "after-cancel"}, &reply); err != nil {
				t.Fatal(err)
			}
		})
	}
}

type shortPending struct{ PendingFile }

func (p *shortPending) Write(data []byte) (int, error) { return p.PendingFile.Write(data[:1]) }

type shortStorage struct{ diskStorage }

func (s *shortStorage) Begin(ctx context.Context, meta protocol.UploadMeta) (PendingFile, error) {
	p, err := s.diskStorage.Begin(ctx, meta)
	return &shortPending{p}, err
}

func TestUploadPartialStorageWriteCannotResume(t *testing.T) {
	s := &shortStorage{diskStorage{root: t.TempDir()}}
	ctx, client, server := uploadFixture(t, false, s, UploadConfig{})
	sum := sha256.Sum256([]byte("abc"))
	var state protocol.UploadState
	if err := callControl(ctx, client, protocol.ControlFileBegin, &protocol.UploadBeginRequest{ID: "short", Meta: protocol.UploadMeta{Hash: contentID([]byte("abc")), Size: 3, SHA256: sum[:]}, ChannelID: activeChannelID(client.Session())}, &state); err != nil {
		t.Fatal(err)
	}
	server.mu.Lock()
	manager := server.sessions[client.Session().ID()].uploads
	server.mu.Unlock()
	if _, err := manager.chunk(&protocol.UploadChunk{ID: state.ID, Generation: state.Generation, Data: []byte("abc")}); !errors.Is(err, io.ErrShortWrite) {
		t.Fatal(err)
	}
	if _, err := manager.resume(&protocol.UploadResumeRequest{ID: state.ID, Generation: state.Generation, ChannelID: state.ChannelID, ResumeID: "retry"}); err == nil {
		t.Fatal("partial write can append duplicate bytes")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.aborted != 1 {
		t.Fatal("partial storage was not removed")
	}
}

func TestUploadPermissionRevocationAppliesToBothCarriers(t *testing.T) {
	for _, quic := range []bool{false, true} {
		t.Run(map[bool]string{false: "ws", true: "quic"}[quic], func(t *testing.T) {
			storage := &diskStorage{root: t.TempDir()}
			perm := rpc.DenyOnly()
			ctx, client, _ := uploadFixturePermission(t, quic, storage, UploadConfig{ChunkSize: 3}, perm)
			_, err := client.Upload(ctx, rpcclient.UploadOptions{Size: 6, OnProgress: func(int64, int64) { perm.Deny("FileUploader.Chunk") }}, bytes.NewReader([]byte("abcdef")))
			if err == nil {
				t.Fatal("revoked upload permission ignored")
			}
			storage.mu.Lock()
			defer storage.mu.Unlock()
			if storage.committed != 0 || storage.aborted != 1 {
				t.Fatal("revoked upload published or leaked")
			}
		})
	}
}

func TestUploadIdleTimeoutCancelsBlockedStorage(t *testing.T) {
	storage := &blockedStorage{diskStorage: diskStorage{root: t.TempDir()}, entered: make(chan struct{}), abort: make(chan struct{})}
	ctx, client, _ := uploadFixture(t, true, storage, UploadConfig{IdleTimeout: 20 * time.Millisecond})
	done := make(chan error, 1)
	go func() {
		_, err := client.Upload(ctx, rpcclient.UploadOptions{Size: 3}, bytes.NewReader([]byte("abc")))
		done <- err
	}()
	select {
	case <-storage.entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	select {
	case <-storage.abort:
	case <-time.After(500 * time.Millisecond):
		t.Fatal("idle timeout left storage write blocked")
	}
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("expired upload succeeded")
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("expired stream did not close")
	}
}

func TestUploadRejectsUnknownChannelBeforeStorage(t *testing.T) {
	storage := &diskStorage{root: t.TempDir()}
	ctx, client, _ := uploadFixture(t, false, storage, UploadConfig{})
	sum := sha256.Sum256([]byte("abc"))
	var state protocol.UploadState
	if err := callControl(ctx, client, protocol.ControlFileBegin, &protocol.UploadBeginRequest{ID: "alien-channel", Meta: protocol.UploadMeta{Hash: contentID([]byte("abc")), Size: 3, SHA256: sum[:]}, ChannelID: "other-session-channel"}, &state); err == nil {
		t.Fatal("upload accepted unrelated channel")
	}
	files, _ := os.ReadDir(storage.root)
	if len(files) != 0 {
		t.Fatal("invalid channel allocated storage")
	}
}

func TestUploadIntegrityQuotaAndSessionOwnership(t *testing.T) {
	storage := &diskStorage{root: t.TempDir()}
	ctx, client, _ := uploadFixture(t, false, storage, UploadConfig{})
	_, other, _ := uploadFixture(t, true, storage, UploadConfig{})

	channel := activeChannelID(client.Session())

	digest := sha256.Sum256([]byte("def"))
	var state protocol.UploadState
	begin := protocol.UploadBeginRequest{ID: "owned", Meta: protocol.UploadMeta{Hash: contentID([]byte("def")), Size: 3, SHA256: digest[:]}, ChannelID: channel}
	if err := callControl(ctx, client, protocol.ControlFileBegin, &begin, &state); err != nil {
		t.Fatal(err)
	}
	var reply struct{}
	if err := callControl(ctx, other, protocol.ControlFileAbort, &protocol.UploadRequest{ID: "owned", Generation: 1}, &reply); err == nil {
		t.Fatal("another session aborted upload")
	}
	second := begin
	second.ID = "over-quota"
	if err := callControl(ctx, client, protocol.ControlFileBegin, &second, &state); err == nil {
		t.Fatal("concurrent quota ignored")
	}
	for _, offset := range []int64{-1, 1, math.MaxInt64} {
		if err := callControl(ctx, client, protocol.ControlFileChunk, &protocol.UploadChunk{ID: "owned", Generation: 1, Offset: offset, Data: []byte("a")}, &state); err == nil {
			t.Fatal("invalid gap/offset accepted")
		}
	}
	if err := callControl(ctx, client, protocol.ControlFileChunk, &protocol.UploadChunk{ID: "owned", Generation: 1, Data: []byte("abc")}, &state); err != nil {
		t.Fatal(err)
	}
	var file protocol.StoredFile
	if err := callControl(ctx, client, protocol.ControlFileFinish, &protocol.UploadRequest{ID: "owned", Generation: 1}, &file); err == nil {
		t.Fatal("wrong SHA-256 published")
	}
	if err := callControl(ctx, client, protocol.ControlFileAbort, &protocol.UploadRequest{ID: "owned", Generation: 1}, &reply); err != nil {
		t.Fatal(err)
	}
	if err := callControl(ctx, client, protocol.ControlFileBegin, &second, &state); err != nil {
		t.Fatal("Abort did not release quota")
	}
	if err := callControl(ctx, client, protocol.ControlFileAbort, &protocol.UploadRequest{ID: second.ID, Generation: 1}, &reply); err != nil {
		t.Fatal(err)
	}
	storage.mu.Lock()
	defer storage.mu.Unlock()
	if storage.committed != 0 || storage.aborted != 2 {
		t.Fatal("unverified partial data remained")
	}
}
