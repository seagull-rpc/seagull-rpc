package rotation

import (
	"bytes"
	"crypto/ed25519"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"

	"github.com/v-grabko1999/seagull-rpc/internal/privatefile"
)

// FileStore keeps only signed public transitions. The zero value uses the
// OS user configuration directory, outside both bin and the server's data.
type FileStore struct{ Dir string }

func (s FileStore) path(key ed25519.PublicKey) (string, error) {
	if len(key) != ed25519.PublicKeySize {
		return "", ErrInvalid
	}
	dir := s.Dir
	if dir == "" {
		base, err := os.UserConfigDir()
		if err != nil {
			return "", err
		}
		dir = filepath.Join(base, "seagull", "rpc-trust")
	}
	return filepath.Join(dir, hex.EncodeToString(key)+".rotation"), nil
}

// Load returns the stored transition from key. It returns nil, nil on a miss.
func (s FileStore) Load(key ed25519.PublicKey) ([]byte, error) {
	path, err := s.path(key)
	if err != nil {
		return nil, err
	}
	b, err := privatefile.Read(path, RecordSize)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	return b, err
}

// Save stores the record for key. Saving the same record again succeeds,
// and a different record cannot replace it.
func (s FileStore) Save(key ed25519.PublicKey, record []byte) error {
	path, err := s.path(key)
	if err != nil {
		return err
	}
	if len(record) != RecordSize {
		return ErrInvalid
	}
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	if err := privatefile.CheckDir(dir); err != nil {
		return err
	}
	err = privatefile.WriteExclusive(path, record)
	if !errors.Is(err, os.ErrExist) {
		return err
	}
	current, err := s.Load(key)
	if err != nil {
		return err
	}
	if !bytes.Equal(current, record) {
		return ErrRollback
	}
	return nil
}
