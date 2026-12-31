package server

import (
	"context"
	"errors"
	"fmt"

	"github.com/v-grabko1999/seagull-rpc/internal/drivercontrol"
	"github.com/v-grabko1999/seagull-rpc/internal/speedtest"
	"github.com/v-grabko1999/seagull-rpc/protocol"
	rpc "github.com/v-grabko1999/seagull-rpc/rpc"
)

// registerInternalControls binds library-owned operations directly to this
// authenticated session. They never enter the application's RPC Registry.
func (s *Session) registerInternalControls() error {
	speedHandler := func(message *rpc.Message) (any, error) { return speedtest.Respond(s.endpoint, &s.speedTest, message) }
	handlers := map[string]func(*rpc.Message) (any, error){
		protocol.ControlSpeedDownload: speedHandler,
		protocol.ControlSpeedUpload:   speedHandler,
		protocol.ControlSpeedRun:      s.internalSpeedTest,
	}
	if s.uploads != nil {
		handlers[protocol.ControlFileBegin] = s.internalFileBegin
		handlers[protocol.ControlFileAbort] = s.internalFileAbort
		handlers[protocol.ControlFileExists] = s.internalFileExists
		handlers[protocol.ControlFileChunk] = s.internalFileChunk
		handlers[protocol.ControlFileResume] = s.internalFileResume
		handlers[protocol.ControlFileFinish] = s.internalFileFinish
	}
	for name, run := range handlers {
		handler := run
		if err := s.endpoint.Controls(drivercontrol.Key{}).SetCorrelatedHandler(name, func(message *rpc.Message) {
			var result any
			err := message.Context.Err()
			if err == nil {
				result, err = handler(message)
			}
			_ = s.endpoint.Controls(drivercontrol.Key{}).Reply(message, result, err)
		}); err != nil {
			return fmt.Errorf("install internal control %s: %w", name, err)
		}
	}
	return nil
}

// Maintain existing role policy for file operations even though the wire
// methods have moved out of the public application Registry. FileStorage
// still enforces its own per-user/destination checks.
func (s *Session) requireFilePermission(operation string) error {
	if !s.endpoint.Allows("FileUploader." + operation) {
		return errors.New("forbidden: function is not permitted")
	}
	return nil
}

func (s *Session) decodeInternal(message *rpc.Message, target any) error {
	if message == nil || message.ID == 0 {
		return errors.New("invalid internal control request")
	}
	return s.endpoint.UnmarshalArgs(message, target)
}

func (s *Session) internalFileExists(message *rpc.Message) (any, error) {
	if err := s.requireFilePermission("Exists"); err != nil {
		return nil, err
	}
	var req protocol.UploadLookupRequest
	if err := s.decodeInternal(message, &req); err != nil {
		return nil, err
	}
	if !validContentID(req.Hash) || len(req.Destination) > 1024 {
		return nil, errors.New("invalid file lookup request")
	}
	var exists bool
	if lookup, ok := s.uploads.storage.(FileLookup); ok {
		ctx := context.WithValue(message.Context, sessionContextKey{}, s)
		var err error
		exists, err = lookup.Exists(ctx, req.Destination, req.Hash)
		if err != nil {
			return nil, err
		}
	}
	return protocol.UploadLookupResult{Exists: exists}, nil
}

func (s *Session) internalFileBegin(message *rpc.Message) (any, error) {
	if err := s.requireFilePermission("Begin"); err != nil {
		return nil, err
	}
	var req protocol.UploadBeginRequest
	if err := s.decodeInternal(message, &req); err != nil {
		return nil, err
	}
	state, err := s.uploads.begin(&req)
	if err != nil {
		return nil, err
	}
	return &state, nil
}
func (s *Session) internalFileChunk(message *rpc.Message) (any, error) {
	if err := s.requireFilePermission("Chunk"); err != nil {
		return nil, err
	}
	var req protocol.UploadChunk
	if err := s.decodeInternal(message, &req); err != nil {
		return nil, err
	}
	state, err := s.uploads.chunk(&req)
	if err != nil {
		return nil, err
	}
	return &state, nil
}
func (s *Session) internalFileFinish(message *rpc.Message) (any, error) {
	if err := s.requireFilePermission("Finish"); err != nil {
		return nil, err
	}
	var req protocol.UploadRequest
	if err := s.decodeInternal(message, &req); err != nil {
		return nil, err
	}
	return s.uploads.finish(&req)
}
func (s *Session) internalFileResume(message *rpc.Message) (any, error) {
	if err := s.requireFilePermission("Resume"); err != nil {
		return nil, err
	}
	var req protocol.UploadResumeRequest
	if err := s.decodeInternal(message, &req); err != nil {
		return nil, err
	}
	state, err := s.uploads.resume(&req)
	if err != nil {
		return nil, err
	}
	return &state, nil
}
func (s *Session) internalFileAbort(message *rpc.Message) (any, error) {
	if err := s.requireFilePermission("Abort"); err != nil {
		return nil, err
	}
	var req protocol.UploadRequest
	if err := s.decodeInternal(message, &req); err != nil {
		return nil, err
	}
	if err := s.uploads.abort(req.ID, req.Generation); err != nil {
		return nil, err
	}
	return struct{}{}, nil
}
