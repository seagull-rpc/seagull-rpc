package client

import (
	"context"

	"github.com/v-grabko1999/seagull-rpc/channel"
	"github.com/v-grabko1999/seagull-rpc/protocol"
	"github.com/v-grabko1999/seagull-rpc/rpc"
)

// A bound stream keeps its transfer generation across concurrent calls.
func (s *Session) uploadLane(ctx context.Context, state protocol.UploadState) (rpc.Lane, error) {
	var opts channel.StreamOptions
	if state.Stream {
		opts.Binding = channel.Binding{PathID: state.ChannelID, ID: state.ID, Generation: state.Generation}
	}
	stream, err := s.conn.OpenStream(ctx, opts)
	return stream.Lane, err
}
