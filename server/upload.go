package server

import (
	"bytes"
	"context"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"hash"
	"io"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/v-grabko1999/seagull-rpc/internal/drivercheck"
	"github.com/v-grabko1999/seagull-rpc/protocol"
)

// UploadConfig limits transfer resources per session. Zero fields select defaults.
type UploadConfig struct {
	// MaxFileSize is the largest accepted file size in bytes.
	// The default is 512 MiB.
	MaxFileSize int64

	// ChunkSize is the maximum number of bytes per chunk.
	// The default is 64 KiB. The maximum is 1 MiB.
	ChunkSize int

	// MaxConcurrent limits simultaneous uploads. The default is one.
	// The maximum is 16.
	MaxConcurrent int

	// IdleTimeout is how long to keep an inactive upload.
	// The default is one minute.
	IdleTimeout time.Duration
}

func (c UploadConfig) validate() error {
	if c.MaxFileSize < 0 || c.ChunkSize < 0 || c.ChunkSize > 1<<20 || c.MaxConcurrent < 0 || c.MaxConcurrent > 16 || c.IdleTimeout < 0 {
		return errors.New("invalid upload limits")
	}
	return nil
}

func (c UploadConfig) normalized() UploadConfig {
	if c.MaxFileSize == 0 {
		c.MaxFileSize = 512 << 20
	}
	if c.ChunkSize == 0 {
		c.ChunkSize = 64 << 10
	}
	if c.MaxConcurrent == 0 {
		c.MaxConcurrent = 1
	}
	if c.IdleTimeout == 0 {
		c.IdleTimeout = time.Minute
	}
	return c
}

type fileTransfer struct {
	mu           sync.Mutex
	id           string
	meta         protocol.UploadMeta
	generation   uint64
	generationMu sync.Mutex
	channelID    string
	offset       int64
	hash         hash.Hash
	contentHash  hash.Hash
	sink         PendingFile
	complete     bool
	aborted      bool
	cleanupDone  bool
	file         protocol.StoredFile
	timer        *time.Timer
	resumeID     string
	ctx          context.Context
	cancel       context.CancelFunc
	idleEpoch    uint64
	idleMu       sync.Mutex
	streamID     string
	closeStream  func() error
	seenStreams  map[string]bool
}

type uploadManager struct {
	session   *Session
	storage   FileStorage
	config    UploadConfig
	mu        sync.Mutex
	transfers map[string]*fileTransfer
	active    atomic.Int64
	closed    bool
}

type sessionContextKey struct{}

// SessionFromContext returns the authorized session to the application's FileStorage.
func SessionFromContext(ctx context.Context) *Session {
	session, _ := ctx.Value(sessionContextKey{}).(*Session)
	return session
}

func (s *Session) setupUploads(storage FileStorage, config UploadConfig) {
	if storage != nil {
		s.uploads = &uploadManager{session: s, storage: storage, config: config.normalized(), transfers: make(map[string]*fileTransfer)}
	}
}

func (m *uploadManager) lookup(id string) (*fileTransfer, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return nil, errors.New("upload session closed")
	}
	transfer := m.transfers[id]
	if transfer == nil {
		return nil, errors.New("upload does not belong to this session")
	}
	return transfer, nil
}

func (m *uploadManager) begin(request *protocol.UploadBeginRequest) (protocol.UploadState, error) {
	c := m.config
	if request.ID == "" || len(request.ID) > 128 || request.Meta.Size < 0 || request.Meta.Size > c.MaxFileSize || len(request.Meta.SHA256) != 32 || !validContentID(request.Meta.Hash) || len(request.Meta.Destination) > 1024 {
		return protocol.UploadState{}, errors.New("invalid upload size or metadata")
	}
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return protocol.UploadState{}, errors.New("upload session closed")
	}
	if old := m.transfers[request.ID]; old != nil {
		m.mu.Unlock()
		old.mu.Lock()
		defer old.mu.Unlock()
		if old.aborted {
			return protocol.UploadState{}, errors.New("upload already canceled")
		}
		if old.meta.Hash != request.Meta.Hash || old.meta.Size != request.Meta.Size || old.meta.Destination != request.Meta.Destination || !bytes.Equal(old.meta.SHA256, request.Meta.SHA256) {
			return protocol.UploadState{}, errors.New("upload ID reused with different metadata")
		}
		return m.state(old), nil
	}
	validChannel := m.session.Stats().HasPath(request.ChannelID)
	if !validChannel {
		m.mu.Unlock()
		return protocol.UploadState{}, errors.New("upload requires a channel from this session")
	}
	if m.active.Load() >= int64(c.MaxConcurrent) || len(m.transfers) >= 1024 {
		m.mu.Unlock()
		return protocol.UploadState{}, errors.New("upload quota exhausted")
	}
	ctx, cancel := context.WithCancel(context.WithValue(m.session.ctx, sessionContextKey{}, m.session))
	transfer := &fileTransfer{id: request.ID, meta: request.Meta, generation: 1, channelID: request.ChannelID, hash: sha256.New(), contentHash: sha1.New(), ctx: ctx, cancel: cancel}
	// The reservation gives Abort access to the context while storage.Begin is running.
	transfer.mu.Lock()
	defer transfer.mu.Unlock()
	m.transfers[request.ID] = transfer
	m.active.Add(1)
	m.mu.Unlock()
	m.resetTimer(transfer)
	sink, err := m.storage.Begin(ctx, request.Meta)
	if !drivercheck.Nil(sink) {
		transfer.sink = sink
	} else if err == nil {
		err = errors.New("store returned an empty PendingFile")
	}
	if err == nil {
		err = ctx.Err()
	}
	if err != nil {
		_ = m.abortLocked(transfer)
		return protocol.UploadState{}, err
	}
	return m.state(transfer), nil
}

func (m *uploadManager) state(t *fileTransfer) protocol.UploadState {
	stats := m.session.Stats()
	stream := stats.BoundStreams && stats.PathID == t.channelID
	return protocol.UploadState{ID: t.id, Generation: t.generation, Offset: t.offset, ChunkSize: m.config.ChunkSize, ChannelID: t.channelID, Stream: stream, Complete: t.complete, File: t.file}
}

func (m *uploadManager) resetTimer(t *fileTransfer) {
	t.idleMu.Lock()
	defer t.idleMu.Unlock()
	if t.timer != nil {
		t.timer.Stop()
	}
	t.idleEpoch++
	epoch := t.idleEpoch
	t.timer = time.AfterFunc(m.config.IdleTimeout, func() {
		t.idleMu.Lock()
		if t.idleEpoch != epoch {
			t.idleMu.Unlock()
			return
		}
		t.cancel()
		t.idleMu.Unlock()
		t.mu.Lock()
		defer t.mu.Unlock()
		_ = m.abortLocked(t)
	})
}

func (t *fileTransfer) stopTimer() {
	t.idleMu.Lock()
	defer t.idleMu.Unlock()
	t.idleEpoch++
	if t.timer != nil {
		t.timer.Stop()
	}
}

func (m *uploadManager) chunk(request *protocol.UploadChunk) (protocol.UploadState, error) {
	transfer, err := m.lookup(request.ID)
	if err != nil {
		return protocol.UploadState{}, err
	}
	transfer.mu.Lock()
	defer transfer.mu.Unlock()
	if transfer.aborted || transfer.complete || request.Generation != transfer.generation {
		return protocol.UploadState{}, errors.New("inactive upload generation")
	}
	if len(request.Data) == 0 || len(request.Data) > m.config.ChunkSize || request.Offset < 0 || request.Offset > transfer.offset || int64(len(request.Data)) > transfer.meta.Size-request.Offset {
		return protocol.UploadState{}, errors.New("invalid offset or chunk size")
	}
	if request.Offset < transfer.offset {
		if request.Offset+int64(len(request.Data)) > transfer.offset {
			return protocol.UploadState{}, errors.New("chunk partially overlaps the confirmed prefix")
		}
		return m.state(transfer), nil
	}
	n, err := transfer.sink.Write(request.Data)
	if err != nil || n != len(request.Data) {
		_ = m.abortLocked(transfer)
		if err != nil {
			return protocol.UploadState{}, err
		}
		return protocol.UploadState{}, io.ErrShortWrite
	}
	transfer.hash.Write(request.Data)
	transfer.contentHash.Write(request.Data)
	transfer.offset += int64(n)
	m.resetTimer(transfer)
	return m.state(transfer), nil
}

func (m *uploadManager) finish(request *protocol.UploadRequest) (protocol.StoredFile, error) {
	transfer, err := m.lookup(request.ID)
	if err != nil {
		return protocol.StoredFile{}, err
	}
	transfer.mu.Lock()
	defer transfer.mu.Unlock()
	if transfer.complete {
		return transfer.file, nil
	}
	if transfer.aborted || request.Generation != transfer.generation {
		return protocol.StoredFile{}, errors.New("inactive upload generation")
	}
	if transfer.offset != transfer.meta.Size || !bytes.Equal(transfer.hash.Sum(nil), transfer.meta.SHA256) || hex.EncodeToString(transfer.contentHash.Sum(nil)) != transfer.meta.Hash {
		_ = m.abortLocked(transfer)
		return protocol.StoredFile{}, errors.New("upload size, digest, or content ID could not be confirmed")
	}
	file, err := transfer.sink.Commit(transfer.ctx)
	if err != nil {
		return protocol.StoredFile{}, err
	}
	if file.Hash != transfer.meta.Hash {
		_ = m.abortLocked(transfer)
		return protocol.StoredFile{}, errors.New("store returned a different content ID")
	}
	transfer.complete = true
	transfer.file = file
	transfer.stopTimer()
	m.active.Add(-1)
	return file, nil
}

func (m *uploadManager) resume(request *protocol.UploadResumeRequest) (protocol.UploadState, error) {
	if request.ResumeID == "" || len(request.ResumeID) > 128 {
		return protocol.UploadState{}, errors.New("invalid ResumeID")
	}
	transfer, err := m.lookup(request.ID)
	if err != nil {
		return protocol.UploadState{}, err
	}
	transfer.mu.Lock()
	defer transfer.mu.Unlock()
	if transfer.aborted {
		return protocol.UploadState{}, errors.New("upload failed")
	}
	if transfer.complete || request.ResumeID == transfer.resumeID && request.ChannelID == transfer.channelID {
		return m.state(transfer), nil
	}
	// A lost ACK can cause the same Resume to arrive on a different active channel.
	if request.Generation != transfer.generation && request.ResumeID != transfer.resumeID {
		return protocol.UploadState{}, errors.New("stale Resume generation")
	}
	valid := request.ChannelID != "" && m.session.Stats().PathID == request.ChannelID
	if !valid {
		return protocol.UploadState{}, errors.New("Resume requires the active session channel")
	}
	if transfer.generation == ^uint64(0) {
		return protocol.UploadState{}, errors.New("upload generation exhausted")
	}
	transfer.generationMu.Lock()
	if transfer.ctx.Err() != nil {
		transfer.generationMu.Unlock()
		return protocol.UploadState{}, errors.New("upload already canceled")
	}
	transfer.generation++
	transfer.seenStreams = nil
	transfer.generationMu.Unlock()
	if transfer.closeStream != nil {
		_ = transfer.closeStream()
		transfer.closeStream = nil
		transfer.streamID = ""
	}
	transfer.channelID = request.ChannelID
	transfer.resumeID = request.ResumeID
	m.resetTimer(transfer)
	return m.state(transfer), nil
}

func (m *uploadManager) abort(id string, generation ...uint64) error {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return errors.New("upload session closed")
	}
	transfer := m.transfers[id]
	if transfer == nil {
		// Abort may arrive before Begin is dispatched. The tombstone consumes no active
		// quota.
		if id != "" && len(id) <= 128 && len(generation) == 1 && generation[0] == 1 && len(m.transfers) < 1024 {
			ctx, cancel := context.WithCancel(m.session.ctx)
			cancel()
			m.transfers[id] = &fileTransfer{id: id, generation: 1, aborted: true, cleanupDone: true, ctx: ctx, cancel: cancel}
		}
		m.mu.Unlock()
		return errors.New("upload does not belong to this session")
	}
	m.mu.Unlock()
	transfer.generationMu.Lock()
	if len(generation) != 0 && generation[0] != transfer.generation {
		transfer.generationMu.Unlock()
		return errors.New("stale Abort generation")
	}
	transfer.cancel()
	transfer.generationMu.Unlock()
	transfer.mu.Lock()
	defer transfer.mu.Unlock()
	return m.abortLocked(transfer)
}

func (m *uploadManager) abortLocked(t *fileTransfer) error {
	if t.complete || t.cleanupDone {
		return nil
	}
	if !t.aborted {
		t.aborted = true
		t.cancel()
		t.stopTimer()
		m.active.Add(-1)
	}
	if t.sink == nil {
		t.cleanupDone = true
		return nil
	}
	if err := t.sink.Abort(context.Background()); err != nil {
		return err
	}
	t.cleanupDone = true
	return nil
}

func (m *uploadManager) close() {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return
	}
	m.closed = true
	transfers := make([]*fileTransfer, 0, len(m.transfers))
	for _, t := range m.transfers {
		transfers = append(transfers, t)
	}
	m.mu.Unlock()
	for _, t := range transfers {
		t.cancel()
	}
	for _, t := range transfers {
		t.mu.Lock()
		_ = m.abortLocked(t)
		t.mu.Unlock()
	}
}

func validContentID(value string) bool {
	if len(value) != sha1.Size*2 || value != strings.ToLower(value) {
		return false
	}
	_, err := hex.DecodeString(value)
	return err == nil
}
