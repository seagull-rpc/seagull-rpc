package dial

import (
	"context"
	"errors"

	"github.com/v-grabko1999/seagull-rpc/internal/seagull/session"
	"github.com/v-grabko1999/seagull-rpc/internal/seagull/wire"
	"github.com/v-grabko1999/seagull-rpc/protocol"
	"github.com/v-grabko1999/seagull-rpc/rpc"
)

// QUIC file writers bind a generation and dictionary to their native stream.
// The upload loop owns the same exclusive lane on every transport.
func (s *Session) uploadLane(ctx context.Context, state protocol.UploadState) (rpc.Lane, error) {
	c, ok := s.engine.Channel(state.ChannelID)
	if !ok {
		return rpc.Lane{}, session.ErrChannelClosed
	}
	codec, ok := c.Codec.(*wire.Channel)
	if !ok {
		return rpc.Lane{}, errors.New("missing upload codec")
	}
	release, err := s.engine.Hold(c.ID)
	if err != nil {
		return rpc.Lane{}, err
	}
	ch, err := wire.OpenUploadStream(ctx, codec, state)
	if err != nil {
		release()
		return rpc.Lane{}, err
	}
	return rpc.Lane{Codec: ch, Release: func(bool) { ch.Close(); release() }}, nil
}
