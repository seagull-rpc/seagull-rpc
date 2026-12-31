package client

import (
	"bytes"
	"context"
	"crypto/sha1"
	"encoding/hex"
	"errors"
	"net"
	netrpc "net/rpc"
	"sync"
	"testing"
	"time"

	"github.com/v-grabko1999/seagull-rpc/channel"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport"
	"github.com/v-grabko1999/seagull-rpc/internal/drivercontrol"
	"github.com/v-grabko1999/seagull-rpc/internal/seagull/session"
	"github.com/v-grabko1999/seagull-rpc/internal/seagull/wire"
	"github.com/v-grabko1999/seagull-rpc/protocol"
	rpc "github.com/v-grabko1999/seagull-rpc/rpc"
)

// FileUploader simulates receiver ChannelID failures. The client uses the real codecs
// and Endpoint.
type FileUploader struct {
	engine          *session.Engine
	data            []byte
	generation      uint64
	begins, commits int
	rejectCommit    bool
}

func (f *FileUploader) Begin(req *protocol.UploadBeginRequest, out *protocol.UploadState) error {
	active, _ := f.engine.Active()
	if req.ChannelID != active.ID {
		return errors.New("upload requires a channel from this session")
	}
	if f.generation == 0 {
		f.begins++
		f.generation = 1
	}
	*out = protocol.UploadState{ID: req.ID, Generation: f.generation, Offset: int64(len(f.data)), ChannelID: active.ID, ChunkSize: 3}
	return nil
}
func (f *FileUploader) Resume(req *protocol.UploadResumeRequest, out *protocol.UploadState) error {
	active, _ := f.engine.Active()
	if req.ChannelID != active.ID {
		return errors.New("upload channel inactive")
	}
	f.generation++
	*out = protocol.UploadState{ID: req.ID, Generation: f.generation, Offset: int64(len(f.data)), ChannelID: active.ID, ChunkSize: 3}
	return nil
}
func (f *FileUploader) Chunk(req *protocol.UploadChunk, out *protocol.UploadState) error {
	if req.Generation != f.generation || req.Offset != int64(len(f.data)) {
		return errors.New("generation or offset not confirmed")
	}
	f.data = append(f.data, req.Data...)
	*out = protocol.UploadState{ID: req.ID, Generation: f.generation, Offset: int64(len(f.data)), ChannelID: f.engineID(), ChunkSize: 3}
	return nil
}
func (f *FileUploader) engineID() string { ch, _ := f.engine.Active(); return ch.ID }
func (f *FileUploader) Finish(_ *protocol.UploadRequest, out *protocol.StoredFile) error {
	f.commits++
	if f.rejectCommit {
		return errors.New("fixture Commit rejected")
	}
	sum := sha1.Sum(f.data)
	out.Hash = hex.EncodeToString(sum[:])
	return nil
}
func (*FileUploader) Exists(_ *protocol.UploadLookupRequest, out *protocol.UploadLookupResult) error {
	out.Exists = false
	return nil
}
func (*FileUploader) Abort(_ *protocol.UploadRequest, _ *struct{}) error { return nil }

type cutoverRequestCodec struct {
	rpc.Codec
	method  string
	cutover func() error
	once    sync.Once
}

func (c *cutoverRequestCodec) WriteMessage(m *rpc.Message) error {
	var err error
	if m.Func == c.method {
		c.once.Do(func() { err = c.cutover() })
	}
	if err != nil {
		return err
	}
	return c.Codec.WriteMessage(m)
}

// The fake receiver is a library test fixture, not an application service.
// Dispatch through the same private correlated control channel as production.
func installCutoverUploadHandlers(t *testing.T, peer *session.Engine, receiver *FileUploader) {
	t.Helper()
	dispatch := map[string]func(*rpc.Message) (any, error){
		protocol.ControlFileExists: func(msg *rpc.Message) (any, error) {
			var req protocol.UploadLookupRequest
			var res protocol.UploadLookupResult
			if err := peer.Endpoint().UnmarshalArgs(msg, &req); err != nil {
				return nil, err
			}
			err := receiver.Exists(&req, &res)
			return &res, err
		},
		protocol.ControlFileBegin: func(msg *rpc.Message) (any, error) {
			var req protocol.UploadBeginRequest
			var res protocol.UploadState
			if err := peer.Endpoint().UnmarshalArgs(msg, &req); err != nil {
				return nil, err
			}
			err := receiver.Begin(&req, &res)
			return &res, err
		},
		protocol.ControlFileChunk: func(msg *rpc.Message) (any, error) {
			var req protocol.UploadChunk
			var res protocol.UploadState
			if err := peer.Endpoint().UnmarshalArgs(msg, &req); err != nil {
				return nil, err
			}
			err := receiver.Chunk(&req, &res)
			return &res, err
		},
		protocol.ControlFileResume: func(msg *rpc.Message) (any, error) {
			var req protocol.UploadResumeRequest
			var res protocol.UploadState
			if err := peer.Endpoint().UnmarshalArgs(msg, &req); err != nil {
				return nil, err
			}
			err := receiver.Resume(&req, &res)
			return &res, err
		},
		protocol.ControlFileFinish: func(msg *rpc.Message) (any, error) {
			var req protocol.UploadRequest
			var res protocol.StoredFile
			if err := peer.Endpoint().UnmarshalArgs(msg, &req); err != nil {
				return nil, err
			}
			err := receiver.Finish(&req, &res)
			return &res, err
		},
		protocol.ControlFileAbort: func(msg *rpc.Message) (any, error) {
			var req protocol.UploadRequest
			var res struct{}
			if err := peer.Endpoint().UnmarshalArgs(msg, &req); err != nil {
				return nil, err
			}
			err := receiver.Abort(&req, &res)
			return &res, err
		},
	}
	for method, fn := range dispatch {
		handler := fn
		if err := peer.Endpoint().Controls(drivercontrol.Key{}).SetHandler(method, func(msg *rpc.Message) {
			request := *msg
			go func() {
				result, err := handler(&request)
				_ = peer.Endpoint().Controls(drivercontrol.Key{}).Reply(&request, result, err)
			}()
		}); err != nil {
			t.Fatal(err)
		}
	}
}

func uploadCutoverFixture(t *testing.T, method string) (context.Context, *Client, *FileUploader, func(string) error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	t.Cleanup(cancel)
	a, b := frameCodecPair(t)
	registry := rpc.NewRegistry()
	receiver := &FileUploader{}
	// The fake upload receiver is installed exclusively through internal control handlers.
	peer := session.New(ctx, session.Config{ID: "cutover", Profile: "ws", ChannelID: "old", Codec: a, DrainTimeout: time.Minute})
	peerConn := peer.Connection(false, nil)
	if err := peer.Bind(rpc.NewEndpoint(peerConn, registry)); err != nil {
		t.Fatal(err)
	}
	receiver.engine = peer
	installCutoverUploadHandlers(t, peer, receiver)
	var caller *session.Engine
	var migrate func(string) error
	migrate = func(id string) error {
		left, right := frameCodecPair(t)
		if err := peer.Add(id, left, "ws"); err != nil {
			return err
		}
		var target rpc.Codec = right
		if id == "intermediate" {
			target = &cutoverRequestCodec{Codec: right, method: method, cutover: func() error { return migrate("new") }}
		}
		if err := caller.Add(id, target, "ws"); err != nil {
			return err
		}
		if err := peer.Switch(id); err != nil {
			return err
		}
		return caller.Switch(id)
	}
	codec := &cutoverRequestCodec{Codec: b, method: method, cutover: func() error { return migrate("new") }}
	caller = session.New(ctx, session.Config{ID: "cutover", Profile: "ws", ChannelID: "old", Codec: codec, DrainTimeout: time.Minute})
	link := caller.Connection(false, func(context.Context, channel.StreamOptions) (channel.Stream, error) {
		left, right := frameCodecPair(t)
		go func() {
			defer left.Close()
			for {
				var m rpc.Message
				if left.ReadMessage(&m) != nil {
					return
				}
				var chunk protocol.UploadChunk
				var ack protocol.UploadState
				if left.UnmarshalArgs(&m, &chunk) != nil || m.Func != protocol.ControlFileChunk {
					return
				}
				err := receiver.Chunk(&chunk, &ack)
				response := rpc.Message{ID: m.ID, Result: ack}
				if err != nil {
					response.Error = &rpc.Error{Msg: err.Error()}
				}
				if left.WriteMessage(&response) != nil {
					return
				}
			}
		}()
		return channel.Stream{Lane: rpc.Lane{Codec: right, Release: func(bool) { right.Close() }}}, nil
	})
	ep := rpc.NewEndpoint(link, nil)
	if err := caller.Bind(ep); err != nil {
		t.Fatal(err)
	}
	s := &Session{id: "cutover", ctx: caller.Context(), endpoint: ep, conn: link}
	instance := &Client{session: s}
	t.Cleanup(func() { caller.Close(); peer.Close() })
	peer.Start()
	caller.Start()
	go peer.Endpoint().Serve()
	go caller.Endpoint().Serve()
	return ctx, instance, receiver, migrate
}

func TestUploadBeginAndResumeSurviveCutoverBeforeSend(t *testing.T) {
	for _, method := range []string{protocol.ControlFileBegin, protocol.ControlFileResume} {
		t.Run(method, func(t *testing.T) {
			ctx, client, receiver, migrate := uploadCutoverFixture(t, method)
			options := UploadOptions{Size: 6}
			if method == protocol.ControlFileResume {
				options.OnProgress = func(confirmed, total int64) {
					if confirmed == 3 {
						if err := migrate("intermediate"); err != nil {
							t.Error(err)
						}
					}
				}
			}
			file, err := client.Upload(ctx, options, bytes.NewReader([]byte("abcdef")))
			if err != nil {
				t.Fatal(err)
			}
			if file.Hash != "1f8ac10f23c5b5bc1167bda84b833e5c057a77d2" || receiver.begins != 1 || receiver.commits != 1 || !bytes.Equal(receiver.data, []byte("abcdef")) {
				t.Fatalf("upload changed: file=%+v begins=%d commits=%d data=%q", file, receiver.begins, receiver.commits, receiver.data)
			}
		})
	}
}

func TestUploadFinishServerErrorIsNotRetriedAfterCutover(t *testing.T) {
	ctx, client, receiver, _ := uploadCutoverFixture(t, protocol.ControlFileFinish)
	receiver.rejectCommit = true
	codec := session.FromContext(client.Session().Context())
	// A terminal reply must win even if an unconfirmed route never becomes writable.
	client.Session().conn = unconfirmed{client.Session().conn}
	_, err := client.Upload(ctx, UploadOptions{Size: 6}, bytes.NewReader([]byte("abcdef")))
	var serverError netrpc.ServerError
	if !errors.As(err, &serverError) || receiver.commits != 1 {
		t.Fatalf("Finish error/commit: %v attempts=%d active=%s", err, receiver.commits, codec.ActiveTransport())
	}
}

func TestUploadResumeRetargetsAfterChannelLoss(t *testing.T) {
	ctx, client, _, _ := uploadCutoverFixture(t, protocol.ControlFileResume)
	s := client.Session()
	active, _ := session.FromContext(s.Context()).Active()
	var state protocol.UploadState
	if err := client.Session().Endpoint().Controls(drivercontrol.Key{}).Call(ctx, protocol.ControlFileBegin, &protocol.UploadBeginRequest{ID: "retarget", ChannelID: active.ID}, &state); err != nil {
		t.Fatal(err)
	}
	req := protocol.UploadResumeRequest{ID: state.ID, Generation: state.Generation, ResumeID: "retarget"}
	if err := s.uploadRPC(ctx, protocol.ControlFileResume, &req, &state); err != nil {
		t.Fatal(err)
	}
	if req.ChannelID != "new" || state.ChannelID != "new" {
		t.Fatalf("Resume did not update the target: request=%+v state=%+v", req, state)
	}
}

type unconfirmed struct{ channel.Conn }

func (c unconfirmed) Stats() channel.Stats {
	state := c.Conn.Stats()
	if state.PathID == "new" {
		state.PathID = ""
	}
	return state
}
func frameCodecPair(t *testing.T) (*wire.Channel, *wire.Channel) {
	t.Helper()
	a, b := net.Pipe()
	key := make([]byte, 32)
	key[0] = 77
	left, err := wire.NewChannel(transport.NewStream(a, nil), key, true, nil)
	if err != nil {
		t.Fatal(err)
	}
	right, err := wire.NewChannel(transport.NewStream(b, nil), key, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { left.Close(); right.Close() })
	return left, right
}
