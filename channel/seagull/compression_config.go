package seagull

import (
	"errors"
	"fmt"
	"io"
	"io/fs"
	"path"

	"github.com/v-grabko1999/seagull-rpc/config"
	"github.com/v-grabko1999/seagull-rpc/internal/compress"
	"github.com/v-grabko1999/seagull-rpc/internal/seagull/wire"
	"github.com/v-grabko1999/seagull-rpc/protocol"
	"github.com/v-grabko1999/seagull-rpc/rpc"
)

// CompressionSettings configures client and node compression independently.
type CompressionSettings struct {
	Clients rpc.Compression
	Nodes   rpc.Compression
}

// ValidateCompression checks whether the settings can be used by [Server.Listen].
func (*Server) ValidateCompression(settings rpc.Compression) error {
	return wire.ValidateCompression(settings)
}

type compressionSection struct {
	Mode       rpc.CompressionMode `json:"mode" ini:"mode"`
	Dictionary string              `json:"dictionary" ini:"dictionary"`
}

// LoadCompression reads the optional compression and node_compression sections from
// JSON or INI. Dictionary paths are relative to the configuration file. Any
// authenticated peer on the corresponding channel can obtain the dictionary.
func LoadCompression(files fs.FS, name string) (CompressionSettings, error) {
	settings, err := config.Load[struct {
		Clients compressionSection `json:"compression" ini:"compression"`
		Nodes   compressionSection `json:"node_compression" ini:"node_compression"`
	}](files, name)
	if err != nil {
		return CompressionSettings{}, err
	}
	clients, err := settings.Clients.load(files, name, wire.DefaultCompression(false))
	if err != nil {
		return CompressionSettings{}, fmt.Errorf("%s: compression: %w", name, err)
	}
	nodes, err := settings.Nodes.load(files, name, wire.DefaultCompression(true))
	if err != nil {
		return CompressionSettings{}, fmt.Errorf("%s: node_compression: %w", name, err)
	}
	return CompressionSettings{Clients: clients, Nodes: nodes}, nil
}

func (section compressionSection) load(files fs.FS, name string, fallback rpc.CompressionMode) (rpc.Compression, error) {
	if section.Mode == "" {
		section.Mode = fallback
	}
	selected, err := wire.SelectCompression(section.Mode, "")
	if err != nil {
		return rpc.Compression{}, err
	}
	policy := rpc.Compression{Mode: selected}
	file := section.Dictionary
	if selected != rpc.CompressionDictionary {
		if file != "" {
			return rpc.Compression{}, errors.New("dictionary requires zstd-dict mode")
		}
		return policy, nil
	}
	if !fs.ValidPath(file) || file == "." {
		return rpc.Compression{}, errors.New("specify a relative path for dictionary")
	}
	f, err := files.Open(path.Join(path.Dir(name), file))
	if err != nil {
		return rpc.Compression{}, err
	}
	data, err := io.ReadAll(io.LimitReader(f, protocol.DictionaryLimit+1))
	if err = errors.Join(err, f.Close()); err != nil {
		return rpc.Compression{}, err
	}
	if len(data) == 0 {
		return rpc.Compression{}, fmt.Errorf("%s: empty dictionary", file)
	}
	if err = compress.ValidateDictionary(data); err != nil {
		return rpc.Compression{}, fmt.Errorf("%s: %w", file, err)
	}
	policy.Dictionary = data
	return policy, nil
}
