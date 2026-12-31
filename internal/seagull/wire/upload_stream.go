package wire

import (
	"errors"

	"github.com/v-grabko1999/seagull-rpc/channel/seagull/protection"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport"
	"github.com/v-grabko1999/seagull-rpc/protocol"
	"github.com/v-grabko1999/seagull-rpc/rpc"
)

// NativeUpload reports whether the negotiated protection can bind an upload
// to a child stream. Otherwise the regular authenticated RPC lane is used.
func (c *Channel) NativeUpload() bool {
	_, streams := c.conn.(transport.BoundStreamMux)
	_, protection := c.frames.(protection.UploadOpener)
	return streams && protection
}

func (c *Channel) UploadCipher(conn transport.FrameConn, header protocol.UploadStreamHeader, server bool) (*Channel, error) {
	opener, ok := c.frames.(protection.UploadOpener)
	if !ok {
		return nil, errors.New("protection driver does not support separate upload streams")
	}
	hash := c.DictionaryHash()
	if header.DictionaryHash != nil {
		hash = *header.DictionaryHash
	}
	dictionary, err := c.Dictionary(hash)
	if err != nil {
		return nil, err
	}
	mode := rpc.CompressionMode(c.CompressionStats().Algorithm)
	if len(dictionary) > 0 {
		mode = rpc.CompressionDictionary
	}
	frames, err := opener.Upload(header.ID, header.Generation, header.StreamID, server)
	if err != nil {
		return nil, errors.Join(err, CloseProtection(frames))
	}
	stream, err := c.formats.NewChannel(conn, frames, dictionary, mode)
	if err != nil {
		return nil, err
	}
	stream.Observe(c.scope, c.transport)
	return stream, nil
}
