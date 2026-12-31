package server

import (
	"context"
	"time"

	"github.com/v-grabko1999/seagull-rpc/channel"
	"github.com/v-grabko1999/seagull-rpc/protocol"
	rpc "github.com/v-grabko1999/seagull-rpc/rpc"
)

func (s *Session) serveUpload(upload channel.Stream) {
	if s.uploads == nil {
		return
	}
	header := upload.Binding
	channelID := header.PathID
	if len(header.ID) > 128 || len(header.StreamID) > 128 || header.StreamID == "" {
		return
	}
	transfer, err := s.uploads.lookup(header.ID)
	if err != nil {
		return
	}
	transfer.mu.Lock()
	valid := transfer.generation == header.Generation && transfer.channelID == channelID && !transfer.aborted && !transfer.complete && transfer.streamID == "" && !transfer.seenStreams[header.StreamID] && len(transfer.seenStreams) < 128
	if valid {
		if transfer.seenStreams == nil {
			transfer.seenStreams = make(map[string]bool)
		}
		transfer.seenStreams[header.StreamID] = true
		transfer.streamID = header.StreamID
		transfer.closeStream = upload.Close
	}
	transfer.mu.Unlock()
	if !valid {
		return
	}
	defer transfer.releaseWriter(header)

	stop := context.AfterFunc(transfer.ctx, func() { upload.Close() })
	defer stop()
	for {
		deadline := time.AfterFunc(s.uploads.config.IdleTimeout, func() { upload.Close() })
		var message rpc.Message
		if err := upload.ReadMessage(&message); !deadline.Stop() || err != nil {
			return
		}
		var chunk protocol.UploadChunk
		if message.Func != protocol.ControlFileChunk || message.ID != 1 || upload.UnmarshalArgs(&message, &chunk) != nil || chunk.ID != header.ID || chunk.Generation != header.Generation {
			return
		}
		if !s.writeChunkReply(upload, &chunk, message.ID) {
			return
		}
	}

}

func (t *fileTransfer) releaseWriter(header channel.Binding) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.generation == header.Generation && t.streamID == header.StreamID {
		t.streamID = ""
		t.closeStream = nil
	}
}
