package listen

import (
	"encoding/json"

	"github.com/v-grabko1999/seagull-rpc/channel"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport"
	"github.com/v-grabko1999/seagull-rpc/internal/limits"
	"github.com/v-grabko1999/seagull-rpc/internal/seagull/wire"
	"github.com/v-grabko1999/seagull-rpc/protocol"
)

func (s *Session) serveStreams(channelID string, codec *wire.Channel) {
	s.engine.AcceptStreams(channelID, codec, s.secureStream, func(frame transport.FrameConn, encoded []byte) {
		var header protocol.UploadStreamHeader
		if json.Unmarshal(encoded, &header) != nil || len(header.ID) > 128 || len(header.StreamID) > 128 || header.StreamID == "" {
			return
		}
		upload, err := codec.UploadCipher(frame, header, true)
		if err != nil {
			return
		}
		defer upload.Close()
		upload.SetReadLimit(limits.Stream)
		s.engine.Deliver(upload, nil, channel.StreamOptions{Binding: channel.Binding{
			PathID: channelID, ID: header.ID, Generation: header.Generation, StreamID: header.StreamID,
		}})
	}, s.serveBuffers)
}
