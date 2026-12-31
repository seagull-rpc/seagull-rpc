package client

import (
	"context"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"math"
	netrpc "net/rpc"
	"time"

	"github.com/google/uuid"

	"github.com/v-grabko1999/seagull-rpc/internal/drivercontrol"
	"github.com/v-grabko1999/seagull-rpc/protocol"
	rpc "github.com/v-grabko1999/seagull-rpc/rpc"
)

// UploadOptions specifies metadata and progress based on confirmed bytes. The channel
// chooses the transport.
type UploadOptions struct {
	Destination string
	Size        int64
	OnProgress  func(int64, int64)
}

func (s *Session) activeChannel(ctx context.Context) (string, error) {
	for {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		state := s.conn.Stats()
		id := state.PathID
		if id == "" {
			select {
			case <-state.Changed:
				continue
			case <-ctx.Done():
				return "", ctx.Err()
			case <-s.ctx.Done():
				return "", rpc.ErrEndpointClosed
			}
		}
		return id, nil
	}
}

func (s *Session) channelHealthy(id string) bool {
	return s.conn.Stats().HasPath(id)
}

func (s *Session) uploadRPC(ctx context.Context, method string, args, reply any) error {
	for {
		before, err := s.activeChannel(ctx)
		if err != nil {
			return err
		}
		switch request := args.(type) {
		case *protocol.UploadBeginRequest:
			request.ChannelID = before
		case *protocol.UploadResumeRequest:
			request.ChannelID = before
		}
		err = s.endpoint.Controls(drivercontrol.Key{}).Call(ctx, method, args, reply)
		if err == nil {
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		var serverError netrpc.ServerError
		isServerError := errors.As(err, &serverError)
		if isServerError {
			// Begin and Resume metadata can go stale before the asynchronous send.
			// Retry only those idempotent requests after a channel switch. An
			// application error from Exists or Finish is final.
			switch args.(type) {
			case *protocol.UploadBeginRequest, *protocol.UploadResumeRequest:
			default:
				return err
			}
		}
		after, changeErr := s.activeChannel(ctx)
		if changeErr != nil {
			if isServerError {
				return err
			}
			return changeErr
		}
		if before == after && s.channelHealthy(before) {
			return err
		}
	}
}

// Upload transfers a seekable source and resumes at the confirmed offset after
// migration.
func (b *Client) Upload(ctx context.Context, options UploadOptions, source io.ReadSeeker) (file protocol.StoredFile, returnedErr error) {
	if err := ctx.Err(); err != nil {
		return protocol.StoredFile{}, err
	}
	session := b.Session()
	if session == nil {
		return protocol.StoredFile{}, errors.New("missing upload session")
	}
	if options.Size < 0 || options.Size == math.MaxInt64 || source == nil {
		return protocol.StoredFile{}, errors.New("invalid upload source")
	}
	if _, err := source.Seek(0, io.SeekStart); err != nil {
		return protocol.StoredFile{}, err
	}
	digest := sha256.New()
	contentDigest := sha1.New()
	n, err := io.Copy(io.MultiWriter(digest, contentDigest), io.LimitReader(uploadContextReader{ctx, source}, options.Size+1))
	if err != nil {
		return protocol.StoredFile{}, err
	}
	if n != options.Size {
		return protocol.StoredFile{}, errors.New("source length does not match the declared size")
	}
	fileID := hex.EncodeToString(contentDigest.Sum(nil))
	var lookup protocol.UploadLookupResult
	if err := session.uploadRPC(ctx, protocol.ControlFileExists, &protocol.UploadLookupRequest{Destination: options.Destination, Hash: fileID}, &lookup); err != nil {
		return protocol.StoredFile{}, err
	}
	if lookup.Exists {
		if options.OnProgress != nil {
			options.OnProgress(options.Size, options.Size)
		}
		return protocol.StoredFile{Hash: fileID}, nil
	}
	id := uuid.NewString()
	channelID, err := session.activeChannel(ctx)
	if err != nil {
		return protocol.StoredFile{}, err
	}
	meta := protocol.UploadMeta{Destination: options.Destination, Hash: fileID, Size: options.Size, SHA256: digest.Sum(nil)}
	state := protocol.UploadState{Generation: 1}
	defer func() {
		if returnedErr != nil {
			abortCtx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			var reply struct{}
			if err := session.endpoint.Controls(drivercontrol.Key{}).Call(abortCtx, protocol.ControlFileAbort, &protocol.UploadRequest{ID: id, Generation: state.Generation}, &reply); err == nil || abortCtx.Err() != nil {
				return
			}
			// A lost Resume ACK can leave the client's generation stale. One idempotent
			// Begin and a second Abort share a deadline.
			channelID, err := session.activeChannel(abortCtx)
			if err != nil {
				return
			}
			generation := state.Generation
			var confirmed protocol.UploadState
			if err := session.endpoint.Controls(drivercontrol.Key{}).Call(abortCtx, protocol.ControlFileBegin, &protocol.UploadBeginRequest{ID: id, Meta: meta, ChannelID: channelID}, &confirmed); err == nil {
				generation = confirmed.Generation
			}
			// A canceled transfer rejects Begin but may require another Abort with the
			// same generation after a temporary storage error.
			_ = session.endpoint.Controls(drivercontrol.Key{}).Call(abortCtx, protocol.ControlFileAbort, &protocol.UploadRequest{ID: id, Generation: generation}, &reply)
		}
	}()
	if err := session.uploadRPC(ctx, protocol.ControlFileBegin, &protocol.UploadBeginRequest{ID: id, Meta: meta, ChannelID: channelID}, &state); err != nil {
		return protocol.StoredFile{}, err
	}
	if state.ChunkSize <= 0 || state.ChunkSize > 1<<20 || state.Offset < 0 || state.Offset > options.Size {
		return protocol.StoredFile{}, errors.New("invalid receiver limits")
	}
	var stream rpc.Lane
	var stop func() bool
	release := func(ok bool) {
		if stream.Codec == nil {
			return
		}
		if stop != nil && !stop() {
			ok = false
		}
		stream.Release(ok)
		stream = rpc.Lane{}
		stop = nil
	}
	defer func() { release(returnedErr == nil) }()
	bind := func() error {
		release(false)
		if _, err := source.Seek(state.Offset, io.SeekStart); err != nil {
			return err
		}
		if state.Offset >= options.Size {
			return nil
		}
		lane, err := session.uploadLane(ctx, state)
		if err != nil {
			return err
		}
		stream = lane
		stop = context.AfterFunc(ctx, func() { lane.Close() })
		return nil
	}
	resume := func() error {
		target, err := session.activeChannel(ctx)
		if err != nil {
			return err
		}
		req := protocol.UploadResumeRequest{ID: id, Generation: state.Generation, ChannelID: target, ResumeID: uuid.NewString()}
		if err := session.uploadRPC(ctx, protocol.ControlFileResume, &req, &state); err != nil {
			return err
		}
		return bind()
	}
	if err := bind(); err != nil {
		if !session.channelHealthy(state.ChannelID) {
			err = resume()
		}
		if err != nil {
			return protocol.StoredFile{}, err
		}
	}
	buffer := make([]byte, state.ChunkSize)
	for state.Offset < options.Size {
		if err := ctx.Err(); err != nil {
			return protocol.StoredFile{}, err
		}
		active, err := session.activeChannel(ctx)
		if err != nil {
			return protocol.StoredFile{}, err
		}
		if active != state.ChannelID {
			if err := resume(); err != nil {
				return protocol.StoredFile{}, err
			}
			continue
		}
		want := int64(len(buffer))
		if remaining := options.Size - state.Offset; remaining < want {
			want = remaining
		}
		if _, err := io.ReadFull(source, buffer[:want]); err != nil {
			return protocol.StoredFile{}, err
		}
		chunk := protocol.UploadChunk{ID: id, Generation: state.Generation, Offset: state.Offset, Data: buffer[:want]}
		{
			m := rpc.Message{Func: protocol.ControlFileChunk, ID: 1, Args: chunk, Context: ctx}
			err = stream.WriteMessage(&m)
			if err == nil {
				var message rpc.Message
				err = stream.ReadMessage(&message)
				if err == nil && message.Error != nil {
					err = netrpc.ServerError(message.Error.Msg)
				}
				if err == nil {
					if message.ID != m.ID || message.Func != "" {
						return protocol.StoredFile{}, errors.New("invalid chunk acknowledgement")
					}
					var ack protocol.UploadState
					err = stream.UnmarshalResult(&message, &ack)
					if err == nil {
						if ack.ID != id || ack.Generation != state.Generation || ack.Offset != state.Offset+want || ack.ChannelID != state.ChannelID || ack.Stream != state.Stream {
							return protocol.StoredFile{}, errors.New("invalid chunk offset")
						}
						state = ack
					}
				}
			}
		}
		if err != nil {
			if ctx.Err() != nil {
				return protocol.StoredFile{}, ctx.Err()
			}
			current, changeErr := session.activeChannel(ctx)
			if changeErr != nil {
				return protocol.StoredFile{}, changeErr
			}
			var serverError netrpc.ServerError
			if current == state.ChannelID && errors.As(err, &serverError) {
				return protocol.StoredFile{}, err
			}
			if current == state.ChannelID && stream.Codec == nil {
				return protocol.StoredFile{}, err
			}
			if err := resume(); err != nil {
				return protocol.StoredFile{}, err
			}
			continue
		}
		if options.OnProgress != nil {
			options.OnProgress(state.Offset, options.Size)
		}
	}
	if err := session.uploadRPC(ctx, protocol.ControlFileFinish, &protocol.UploadRequest{ID: id, Generation: state.Generation}, &file); err != nil {
		return protocol.StoredFile{}, err
	}
	if file.Hash != fileID {
		return protocol.StoredFile{}, errors.New("server returned a different content ID")
	}
	return file, nil
}

type uploadContextReader struct {
	ctx    context.Context
	reader io.Reader
}

func (r uploadContextReader) Read(data []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.reader.Read(data)
}
