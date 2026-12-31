package wire

import (
	"errors"
	"fmt"
	"regexp"

	"github.com/v-grabko1999/seagull-rpc/channel/seagull/protection"
	"github.com/v-grabko1999/seagull-rpc/compression"
	"github.com/v-grabko1999/seagull-rpc/internal/compress"
	"github.com/v-grabko1999/seagull-rpc/internal/drivercheck"
	"github.com/v-grabko1999/seagull-rpc/internal/seagull/standard"
	"github.com/v-grabko1999/seagull-rpc/rpc"
	"github.com/v-grabko1999/seagull-rpc/serialization"
	"github.com/v-grabko1999/seagull-rpc/serialization/messagepack"
)

// Formats is immutable for the lifetime of a client or listener. Bootstrap
// chooses the compression ceiling, never an implementation supplied by a peer.
type Formats struct {
	Serializer serialization.Serializer
	Compressor compression.Driver
	Protection string
}

var driverName = regexp.MustCompile(`^[a-z][a-z0-9._-]{0,63}$`)

func NewFormats(s serialization.Serializer, c compression.Driver, mode rpc.CompressionMode, p protection.Driver) (Formats, error) {
	f := Formats{Serializer: messagepack.Serializer{}, Compressor: c, Protection: standard.ID}
	if s != nil {
		if drivercheck.Nil(s) || !driverName.MatchString(s.ID()) {
			return Formats{}, errors.New("invalid RPC serializer ID")
		}
		if s.ID() == f.Serializer.ID() {
			switch s.(type) {
			case messagepack.Serializer, *messagepack.Serializer:
			default:
				return Formats{}, errors.New("the name msgpack is reserved")
			}
		}
		f.Serializer = s
	}
	if c != nil {
		if drivercheck.Nil(c) || !driverName.MatchString(c.ID()) {
			return Formats{}, errors.New("invalid RPC compression ID")
		}
		if mode != "" {
			return Formats{}, errors.New("choose a compression mode or a custom driver")
		}
		switch rpc.CompressionMode(c.ID()) {
		case rpc.CompressionOff, rpc.CompressionZstd, rpc.CompressionDictionary:
			return Formats{}, errors.New("reserved compression driver name")
		}
	} else if _, err := SelectCompression(mode, ""); err != nil {
		return Formats{}, err
	}
	if p != nil {
		if drivercheck.Nil(p) || !driverName.MatchString(p.ID()) || p.ID() == standard.ID {
			return Formats{}, errors.New("invalid or reserved RPC protection ID")
		}
		f.Protection = p.ID()
	}
	return f, nil
}

// Match checks the authenticated identifiers. An omitted identifier denotes
// the standard format only. Custom drivers always require an explicit match.
func (f Formats) Match(serializer, protection string) bool {
	if serializer == "" {
		serializer = (messagepack.Serializer{}).ID()
	}
	if protection == "" {
		protection = standard.ID
	}
	return f.Serializer.ID() == serializer && f.Protection == protection
}

func (f Formats) Select(server, client rpc.CompressionMode) (rpc.CompressionMode, error) {
	if f.Compressor == nil {
		return SelectCompression(server, client)
	}
	if server != client || string(server) != f.Compressor.ID() {
		return "", errors.New("incompatible RPC compression drivers")
	}
	return server, nil
}

func (f Formats) newCompression(mode rpc.CompressionMode, dictionary []byte) (*compress.Codec, error) {
	switch mode {
	case rpc.CompressionOff:
		return compress.PlainCodec(), nil
	case rpc.CompressionZstd:
		return compress.New(nil)
	case rpc.CompressionDictionary:
		return compress.New(dictionary)
	}
	if f.Compressor == nil || f.Compressor.ID() != string(mode) {
		return nil, fmt.Errorf("unknown compression driver %q", mode)
	}
	return compress.NewDriver(f.Compressor)
}
