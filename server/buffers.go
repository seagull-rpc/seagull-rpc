package server

import (
	"context"

	"github.com/v-grabko1999/seagull-rpc/channel"
	"github.com/v-grabko1999/seagull-rpc/internal/drivercontrol"
	"github.com/v-grabko1999/seagull-rpc/protocol"
	"github.com/v-grabko1999/seagull-rpc/rpc"
)

func (s *Session) serveStream(stream channel.Stream) bool {
	if stream.Binding.ID != "" {
		s.serveUpload(stream)
		return false
	}
	c := &rpc.InputLane{Codec: stream.Codec}
	for {
		var m rpc.Message
		if c.ReadMessage(&m) != nil {
			return false
		}
		if m.Func == protocol.ControlFileChunk {
			if s.uploads == nil {
				return false
			}
			var chunk protocol.UploadChunk
			if m.ID != 1 || c.UnmarshalArgs(&m, &chunk) != nil || !s.writeChunkReply(c, &chunk, 1) {
				return false
			}
			continue
		}
		if !s.endpoint.ServeStream(c, &m) {
			return false
		}
	}
}

func (s *Session) writeChunkReply(c rpc.Codec, chunk *protocol.UploadChunk, id uint64) bool {
	var state protocol.UploadState
	err := s.requireFilePermission("Chunk")
	if err == nil {
		state, err = s.uploads.chunk(chunk)
	}
	reply := rpc.Message{ID: id, Result: state}
	if err != nil {
		reply.Result = nil
		reply.Error = &rpc.Error{Msg: err.Error()}
	}
	return c.WriteMessage(&reply) == nil && err == nil
}

// OpenStream starts a reverse RPC on a separate lane.
func (s *Session) OpenStream(ctx context.Context, method string, q any) (*rpc.Stream, error) {
	if err := drivercontrol.CheckMethod(method); err != nil {
		return nil, err
	}
	stream, err := s.conn.OpenStream(ctx, channel.StreamOptions{})
	if err != nil {
		return nil, err
	}
	return s.endpoint.OpenStream(ctx, stream.Lane, method, q)
}
