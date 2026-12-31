package appdata

import (
	"crypto/ed25519"
	"encoding/base64"
	"errors"
	"fmt"
	"path/filepath"
	"strings"

	"github.com/v-grabko1999/seagull-rpc/channel/seagull/rotation"
	"github.com/v-grabko1999/seagull-rpc/internal/privatefile"
)

// ServerKeyFile stores the current seed followed by public rotation records.
const ServerKeyFile = "rpc.key"

// ParseServerPublicKey decodes the public pin embedded in an application.
func ParseServerPublicKey(text string) (ed25519.PublicKey, error) {
	text = strings.TrimSpace(text)
	key, err := base64.StdEncoding.Strict().DecodeString(text)
	if err != nil || len(key) != ed25519.PublicKeySize || base64.StdEncoding.EncodeToString(key) != text {
		return nil, errors.New("invalid public key in seagull/server.pub")
	}
	return key, nil
}

// LoadServerKey accepts a build pinned at any verified step of this deployment.
// A reset begins a fresh history and requires rebuilding the server as well.
func LoadServerKey(dir string, public ed25519.PublicKey) (rotation.Signer, error) {
	if err := privatefile.CheckDir(dir); err != nil {
		return rotation.Signer{}, fmt.Errorf("data directory %s: %w", dir, err)
	}
	path := filepath.Join(dir, ServerKeyFile)
	data, err := privatefile.ReadRange(path, ed25519.SeedSize, rotation.MaxFileSize)
	if err != nil {
		return rotation.Signer{}, fmt.Errorf("private RPC key %s: %w", path, err)
	}
	defer clear(data)
	signer, err := rotation.Open(data)
	if err != nil {
		return rotation.Signer{}, fmt.Errorf("private RPC key %s: %w", path, err)
	}
	if !signer.History.Contains(public) {
		clear(signer.Key)
		return rotation.Signer{}, fmt.Errorf("key %s does not match the embedded seagull/server.pub. Check the data directory or rebuild the application after a key reset", path)
	}
	return signer, nil
}
