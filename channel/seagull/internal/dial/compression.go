package dial

import (
	"context"
	"errors"
	"time"

	"github.com/v-grabko1999/seagull-rpc/internal/compress"
	"github.com/v-grabko1999/seagull-rpc/internal/drivercontrol"
	"github.com/v-grabko1999/seagull-rpc/internal/seagull/wire"
	"github.com/v-grabko1999/seagull-rpc/protocol"
	"github.com/v-grabko1999/seagull-rpc/rpc"
)

func validDictionary(data []byte, info *protocol.DictionaryInfo) bool {
	if len(data) != info.Size || compress.DictionaryHash(data) != info.Hash {
		return false
	}
	return compress.ValidateDictionary(data) == nil
}

// A stream or a migrated channel can offer the already active dictionary.
// The ordinary handshake authenticates the selected hash. A channel that
// starts during the initial download still works without a dictionary.
func (s *Session) activeDictionary() []byte {
	if s.compression != rpc.CompressionDictionary {
		return nil
	}
	current, ok := s.engine.Active()
	if !ok {
		return nil
	}
	codec, ok := current.Codec.(*wire.Channel)
	if !ok {
		return nil
	}
	data, err := codec.Dictionary(codec.DictionaryHash())
	if err != nil {
		return nil
	}
	return data
}

func (s *Session) syncDictionary(channelID string, codec *wire.Channel, info *protocol.DictionaryInfo) {
	store := s.client.config.DictionaryStore
	if info == nil || codec.DictionaryHash() == info.Hash || info.Size < 1 || info.Size > protocol.DictionaryLimit || compress.ValidateDictionaryHash(info.Hash) != nil || info.Hash == "" {
		return
	}
	ctx, cancel := context.WithTimeout(s.ctx, 30*time.Second)
	defer cancel()
	result, err, _ := s.dictionaryLoads.Do(info.Hash, func() (any, error) {
		var data []byte
		var loadErr error
		if store != nil {
			data, loadErr = store.Load(ctx, info.Hash)
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if loadErr == nil && validDictionary(data, info) {
			return append([]byte(nil), data...), nil
		}
		var downloaded protocol.DictionaryResult
		if err := s.endpoint.Controls(drivercontrol.Key{}).Call(ctx, protocol.ControlDictionaryGet, protocol.DictionaryRequest{Hash: info.Hash}, &downloaded); err != nil {
			return nil, err
		}
		if !validDictionary(downloaded.Data, info) {
			return nil, errors.New("received dictionary does not match the server hash")
		}
		// A verified dictionary remains usable in this session if persistence fails.
		if store != nil {
			_ = store.Save(ctx, info.Hash, append([]byte(nil), downloaded.Data...))
		}
		return downloaded.Data, nil
	})
	if err != nil || ctx.Err() != nil {
		return
	}
	if err := codec.PrepareDictionary(result.([]byte)); err != nil {
		return
	}
	var ack struct{}
	if err := s.endpoint.Controls(drivercontrol.Key{}).Call(ctx, protocol.ControlDictionaryUse, protocol.DictionaryRequest{Hash: info.Hash, ChannelID: channelID}, &ack); err != nil {
		return
	}
	if ctx.Err() != nil {
		return
	}
	if err := codec.ActivateDictionary(info.Hash); err != nil && ctx.Err() == nil {
		s.client.config.Logger.WarnContext(ctx, "Failed to activate the compression dictionary")
	}
}
