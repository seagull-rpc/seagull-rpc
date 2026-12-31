package wire

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/google/uuid"

	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport"
	"github.com/v-grabko1999/seagull-rpc/internal/limits"
	"github.com/v-grabko1999/seagull-rpc/protocol"
)

func OpenUploadStream(ctx context.Context, codec *Channel, state protocol.UploadState) (*Channel, error) {
	connection, ok := codec.Frame().(transport.BoundStreamMux)
	if !ok {
		return nil, errors.New("upload streams are not supported")
	}
	hash := codec.DictionaryHash()
	header := protocol.UploadStreamHeader{ID: state.ID, Generation: state.Generation, StreamID: uuid.NewString(), DictionaryHash: &hash}
	encoded, err := json.Marshal(header)
	if err != nil {
		return nil, err
	}
	frame, err := connection.OpenBoundStream(ctx, encoded)
	if err != nil {
		return nil, err
	}
	stop := context.AfterFunc(ctx, func() { frame.Close() })
	success := false
	defer func() {
		if !success {
			stop()
		}
	}()
	upload, err := codec.UploadCipher(frame, header, false)
	if err != nil {
		frame.Close()
		return nil, err
	}
	upload.SetReadLimit(limits.Stream)
	upload.SetCloseHook(stop)
	success = true
	return upload, nil
}
