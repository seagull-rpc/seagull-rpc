package wire

import (
	"errors"

	"github.com/v-grabko1999/seagull-rpc/internal/compress"
	"github.com/v-grabko1999/seagull-rpc/rpc"
)

// DefaultCompression limits the built-in channel for the target registry.
func DefaultCompression(nodes bool) rpc.CompressionMode {
	if nodes {
		return rpc.CompressionOff
	}
	return rpc.CompressionZstd
}

// SelectCompression resolves the mode inside the authenticated bootstrap.
// Dictionary bytes are delivered separately by the existing channel controls.
func SelectCompression(server, client rpc.CompressionMode) (rpc.CompressionMode, error) {
	if server == "" {
		server = DefaultCompression(false)
	}
	if client == "" {
		client = rpc.CompressionDictionary
	}
	for _, mode := range []rpc.CompressionMode{server, client} {
		switch mode {
		case rpc.CompressionOff, rpc.CompressionZstd, rpc.CompressionDictionary:
		default:
			return "", errors.New("unknown RPC compression mode")
		}
	}
	if server == rpc.CompressionOff || client == rpc.CompressionOff {
		return rpc.CompressionOff, nil
	}
	if server == rpc.CompressionZstd || client == rpc.CompressionZstd {
		return rpc.CompressionZstd, nil
	}
	return rpc.CompressionDictionary, nil
}

// ValidateCompression validates a listener's explicit settings before use.
func ValidateCompression(settings rpc.Compression) error {
	if _, err := SelectCompression(settings.Mode, ""); err != nil {
		return err
	}
	if (settings.Mode == rpc.CompressionDictionary) != (len(settings.Dictionary) != 0) {
		return errors.New("a dictionary is required only for zstd-dict mode")
	}
	if len(settings.Dictionary) == 0 {
		return nil
	}
	return compress.ValidateDictionary(settings.Dictionary)
}
