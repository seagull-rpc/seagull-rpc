package server

import (
	"bytes"
	"context"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	rpcclient "github.com/v-grabko1999/seagull-rpc/client"
	"github.com/v-grabko1999/seagull-rpc/protocol"
	rpc "github.com/v-grabko1999/seagull-rpc/rpc"
)

type lookupDiskStorage struct {
	diskStorage
	begins  atomic.Int32
	writes  atomic.Int64
	lookups atomic.Int32
}

func (s *lookupDiskStorage) Exists(ctx context.Context, destination, hash string) (bool, error) {
	if SessionFromContext(ctx) == nil {
		return false, errors.New("unauthorized session")
	}
	s.lookups.Add(1)
	if destination == "forbidden" {
		return false, errors.New("store access denied")
	}
	_, err := os.Stat(filepath.Join(s.root, hash))
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	return err == nil, err
}

func (s *lookupDiskStorage) Begin(ctx context.Context, meta protocol.UploadMeta) (PendingFile, error) {
	s.begins.Add(1)
	pending, err := s.diskStorage.Begin(ctx, meta)
	if err != nil {
		return nil, err
	}
	return &countingDiskPending{PendingFile: pending, storage: s}, nil
}

type countingDiskPending struct {
	PendingFile
	storage *lookupDiskStorage
}

func (p *countingDiskPending) Write(data []byte) (int, error) {
	n, err := p.PendingFile.Write(data)
	p.storage.writes.Add(int64(n))
	return n, err
}

func contentID(data []byte) string { sum := sha1.Sum(data); return hex.EncodeToString(sum[:]) }

func TestContentIDReuseAcrossTransfersTransportsAndSessions(t *testing.T) {
	storage := &lookupDiskStorage{diskStorage: diskStorage{root: t.TempDir()}}
	ctx, ws, _ := uploadFixture(t, false, storage, UploadConfig{})
	_, quic, _ := uploadFixture(t, true, storage, UploadConfig{})
	data := []byte("same raw content")
	upload := func(client *rpcclient.Client, base string, data []byte) {
		t.Helper()
		file, err := client.Upload(ctx, rpcclient.UploadOptions{Destination: base, Size: int64(len(data))}, bytes.NewReader(data))
		if err != nil || file.Hash != contentID(data) {
			t.Fatalf("content ID %q: %v", file.Hash, err)
		}
	}
	upload(ws, "documents", data)
	upload(ws, "documents", data)
	upload(quic, "documents", data)
	ws.Session().Close()
	if err := ws.Reconnect(ctx); err != nil {
		t.Fatal(err)
	}
	upload(ws, "another-allowed-base", data)
	if storage.begins.Load() != 1 || storage.writes.Load() != int64(len(data)) {
		t.Fatalf("duplicate bytes retransmitted: begins=%d bytes=%d", storage.begins.Load(), storage.writes.Load())
	}
	if _, err := ws.Upload(ctx, rpcclient.UploadOptions{Destination: "forbidden", Size: int64(len(data))}, bytes.NewReader(data)); err == nil {
		t.Fatal("existence lookup disclosed forbidden content")
	}
	upload(ws, "documents", []byte("changed raw content"))
	if storage.begins.Load() != 2 {
		t.Fatal("new content not transferred")
	}
}

func TestContentIDRejectsClaimsBeforePublication(t *testing.T) {
	for _, useQUIC := range []bool{false, true} {
		t.Run(map[bool]string{false: "ws", true: "quic"}[useQUIC], func(t *testing.T) {
			storage := &diskStorage{root: t.TempDir()}
			ctx, client, _ := uploadFixture(t, useQUIC, storage, UploadConfig{})
			data := []byte("content")
			digest := sha256.Sum256(data)
			channel, err := activePeerChannel(client.Session(), ctx)
			if err != nil {
				t.Fatal(err)
			}
			for _, claim := range []string{"", strings.Repeat("g", 40), strings.ToUpper(contentID(data))} {
				if err := callControl(ctx, client, protocol.ControlFileBegin, &protocol.UploadBeginRequest{ID: "malformed", Meta: protocol.UploadMeta{Size: int64(len(data)), SHA256: digest[:], Hash: claim}, ChannelID: channel}, &protocol.UploadState{}); err == nil {
					t.Fatal("accepted an invalid content ID")
				}
			}
			var state protocol.UploadState
			request := protocol.UploadBeginRequest{ID: "wrong-claim", Meta: protocol.UploadMeta{Hash: contentID([]byte("other")), Size: int64(len(data)), SHA256: digest[:]}, ChannelID: channel}
			if err := callControl(ctx, client, protocol.ControlFileBegin, &request, &state); err != nil {
				t.Fatal(err)
			}
			changed := request
			changed.Meta.Hash = contentID(data)
			if err := callControl(ctx, client, protocol.ControlFileBegin, &changed, &state); err == nil {
				t.Fatal("transfer ID accepted a different content ID")
			}
			if err := callControl(ctx, client, protocol.ControlFileChunk, &protocol.UploadChunk{ID: request.ID, Generation: 1, Data: data}, &state); err != nil {
				t.Fatal(err)
			}
			if err := callControl(ctx, client, protocol.ControlFileFinish, &protocol.UploadRequest{ID: request.ID, Generation: 1}, &protocol.StoredFile{}); err == nil {
				t.Fatal("published an incorrect content ID")
			}
			storage.mu.Lock()
			commits, aborts := storage.committed, storage.aborted
			storage.mu.Unlock()
			entries, err := os.ReadDir(storage.root)
			if err != nil {
				t.Fatal(err)
			}
			if commits != 0 || aborts != 1 || len(entries) != 0 {
				t.Fatalf("incorrect ID left a file: commits=%d aborts=%d files=%d", commits, aborts, len(entries))
			}
		})
	}
}

func TestContentLookupUsesSessionPermissionBeforeStorage(t *testing.T) {
	storage := &lookupDiskStorage{diskStorage: diskStorage{root: t.TempDir()}}
	permission := rpc.DenyOnly("FileUploader.Exists")
	ctx, client, _ := uploadFixturePermission(t, false, storage, UploadConfig{}, permission)
	data := []byte("content")
	if _, err := client.Upload(ctx, rpcclient.UploadOptions{Size: int64(len(data))}, bytes.NewReader(data)); err == nil {
		t.Fatal("lookup bypassed permissions")
	}
	if storage.lookups.Load() != 0 || storage.begins.Load() != 0 {
		t.Fatal("denied lookup called the store")
	}
}

type changingUploadSource struct {
	reader  *bytes.Reader
	changed []byte
	seeks   int
}

func (s *changingUploadSource) Read(data []byte) (int, error) { return s.reader.Read(data) }

func (s *changingUploadSource) Seek(offset int64, whence int) (int64, error) {
	if offset == 0 && whence == io.SeekStart {
		s.seeks++
		if s.seeks == 2 {
			s.reader = bytes.NewReader(s.changed)
		}
	}
	return s.reader.Seek(offset, whence)
}

func TestChangedSourceCannotPublishCorruptWSOrQUICContent(t *testing.T) {
	for _, quic := range []bool{false, true} {
		t.Run(map[bool]string{false: "ws", true: "quic"}[quic], func(t *testing.T) {
			storage := &diskStorage{root: t.TempDir()}
			ctx, client, _ := uploadFixture(t, quic, storage, UploadConfig{})
			source := &changingUploadSource{reader: bytes.NewReader([]byte("correct")), changed: []byte("corrupt")}
			if _, err := client.Upload(ctx, rpcclient.UploadOptions{Size: 7}, source); err == nil {
				t.Fatal("published a modified source under a different content ID")
			}
			storage.mu.Lock()
			committed, aborted := storage.committed, storage.aborted
			storage.mu.Unlock()
			entries, err := os.ReadDir(storage.root)
			if err != nil {
				t.Fatal(err)
			}
			if committed != 0 || aborted != 1 || len(entries) != 0 {
				t.Fatalf("corrupt file was not removed: commits=%d aborts=%d files=%d", committed, aborted, len(entries))
			}
		})
	}
}
