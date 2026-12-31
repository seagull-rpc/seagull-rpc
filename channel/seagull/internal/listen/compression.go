package listen

import (
	"bytes"
	"errors"

	"github.com/v-grabko1999/seagull-rpc/internal/compress"
	"github.com/v-grabko1999/seagull-rpc/internal/drivercontrol"
	"github.com/v-grabko1999/seagull-rpc/internal/seagull/wire"
	"github.com/v-grabko1999/seagull-rpc/protocol"
	rpc "github.com/v-grabko1999/seagull-rpc/rpc"
)

// serverDictionary holds an immutable copy of the server dictionary.
type serverDictionary struct {
	hash string
	data []byte
}

func newCompressionDictionary(dictionary []byte) *serverDictionary {
	if len(dictionary) == 0 {
		return nil
	}
	return &serverDictionary{hash: compress.DictionaryHash(dictionary), data: bytes.Clone(dictionary)}
}

func (b *Server) dictionaryInfo(mode rpc.CompressionMode) *protocol.DictionaryInfo {
	if mode != rpc.CompressionDictionary || b.dictionary == nil {
		return nil
	}
	return &protocol.DictionaryInfo{Hash: b.dictionary.hash, Size: len(b.dictionary.data)}
}

func (s *Session) internalDictionaryGet(message *rpc.Message) (any, error) {
	var req protocol.DictionaryRequest
	if err := s.endpoint.UnmarshalArgs(message, &req); err != nil {
		return nil, err
	}
	if s.compression != rpc.CompressionDictionary || s.server.dictionary == nil || req.Hash != s.server.dictionary.hash {
		return nil, errors.New("server dictionary not found")
	}
	return protocol.DictionaryResult{Data: s.server.dictionary.data}, nil
}

func (s *Session) internalDictionaryUse(message *rpc.Message) (any, error) {
	var req protocol.DictionaryRequest
	if err := s.endpoint.UnmarshalArgs(message, &req); err != nil {
		return nil, err
	}
	if s.compression != rpc.CompressionDictionary || s.server.dictionary == nil || req.Hash != s.server.dictionary.hash {
		return nil, errors.New("server dictionary not found")
	}
	channel, ok := s.engine.Channel(req.ChannelID)
	if !ok || !channel.Healthy {
		return nil, errors.New("dictionary channel already closed")
	}
	codec, ok := channel.Codec.(*wire.Channel)
	if !ok {
		return nil, errors.New("channel does not support dictionaries")
	}
	if err := codec.PrepareDictionary(s.server.dictionary.data); err != nil {
		return nil, err
	}
	// The client installed its decoder before requesting activation, so the reply can
	// already use the dictionary.
	if err := codec.ActivateDictionary(req.Hash); err != nil {
		return nil, err
	}
	return struct{}{}, nil
}

// A dictionary negotiates per path after bootstrap. These controls never
// enter the application's registry, including during overlapping upgrades.
func (s *Session) registerDictionaryControls() error {
	for name, run := range map[string]func(*rpc.Message) (any, error){
		protocol.ControlDictionaryGet: s.internalDictionaryGet,
		protocol.ControlDictionaryUse: s.internalDictionaryUse,
	} {
		if err := s.endpoint.Controls(drivercontrol.Key{}).SetCorrelatedHandler(name, func(m *rpc.Message) {
			var result any
			err := m.Context.Err()
			if err == nil {
				result, err = run(m)
			}
			_ = s.endpoint.Controls(drivercontrol.Key{}).Reply(m, result, err)
		}); err != nil {
			return err
		}
	}
	return nil
}
