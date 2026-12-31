package main

import (
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/v-grabko1999/seagull-rpc/appdata"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull/rotation"
	"github.com/v-grabko1999/seagull-rpc/internal/privatefile"
)

var publicKeyPath = filepath.Join("seagull", "server.pub")

func newServerKey() (seed, pin []byte, err error) {
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return nil, nil, err
	}
	defer clear(key)
	return key.Seed(), []byte(base64.StdEncoding.EncodeToString(pub) + "\n"), nil
}

func installServerKey(root string, seed []byte) error {
	dir := filepath.Join(root, ".seagull")
	if err := os.Mkdir(dir, 0700); err != nil {
		return err
	}
	if err := privatefile.WriteExclusive(filepath.Join(dir, appdata.ServerKeyFile), seed); err != nil {
		return errors.Join(err, os.Remove(dir))
	}
	return nil
}

func removeServerKey(root string, seed []byte) error {
	dir := filepath.Join(root, ".seagull")
	path := filepath.Join(dir, appdata.ServerKeyFile)
	if _, err := unchanged(path, seed); err != nil {
		return err
	}
	if err := os.Remove(path); err != nil {
		return err
	}
	return os.Remove(dir)
}

type keyAction string

const (
	keyInit   keyAction = "init"
	keyRotate keyAction = "rotate"
	keyReset  keyAction = "reset"
)

// Init is create-only. Rotation requires a matching pair. Reset discards the chain,
// including when the old private key is lost or this is a public-only clone.
func changeServerKey(root string, action keyAction) error {
	if action != keyInit && action != keyRotate && action != keyReset {
		return errors.New("unknown key operation")
	}
	provision := action != keyRotate
	pinPath := filepath.Join(root, publicKeyPath)
	for _, name := range []string{filepath.Dir(pinPath), pinPath} {
		info, err := os.Lstat(name)
		if provision && name == pinPath && errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return fmt.Errorf("expected a project with %s: %w", publicKeyPath, err)
		}
		if name == pinPath && !info.Mode().IsRegular() || name != pinPath && !info.IsDir() {
			return fmt.Errorf("invalid path %s", name)
		}
	}
	dir := filepath.Join(root, ".seagull")
	if provision {
		if err := os.Mkdir(dir, 0700); err != nil && !errors.Is(err, os.ErrExist) {
			return err
		}
	} else if _, err := os.Lstat(dir); errors.Is(err, os.ErrNotExist) {
		return errors.New("rotation requires the current .seagull/rpc.key. To start a new chain of trust, run go tool seagull key reset")
	}
	if err := privatefile.CheckDir(dir); err != nil {
		return fmt.Errorf("%s: %w", dir, err)
	}
	lock := filepath.Join(dir, ".rpc-key.lock")
	if err := os.Mkdir(lock, 0700); err != nil {
		return fmt.Errorf("could not lock the key for replacement: %w", err)
	}
	defer os.Remove(lock)
	path := filepath.Join(dir, appdata.ServerKeyFile)
	var before, old []byte
	if action == keyInit {
		// Never read or replace an existing private key on first setup.
		for _, name := range []string{pinPath, path} {
			if _, err := os.Lstat(name); err == nil {
				return fmt.Errorf("key init requires a project without keys, but %s already exists", name)
			} else if !errors.Is(err, os.ErrNotExist) {
				return err
			}
		}
	} else {
		var err error
		before, err = os.ReadFile(pinPath)
		if err != nil && !(provision && errors.Is(err, os.ErrNotExist)) {
			return err
		}
		old, err = privatefile.ReadRange(path, 0, rotation.MaxFileSize)
		if err != nil && !(provision && errors.Is(err, os.ErrNotExist)) {
			return fmt.Errorf("%s: %w", path, err)
		}
		defer clear(old)
	}
	seed, pin, err := newServerKey()
	if err != nil {
		return err
	}
	defer clear(seed)
	data := seed
	if action == keyRotate {
		pub, err := appdata.ParseServerPublicKey(string(before))
		if err != nil {
			return err
		}
		prev, err := rotation.Open(old)
		if err != nil {
			return err
		}
		defer clear(prev.Key)
		if !prev.History.Current(pub) {
			return errors.New("seagull/server.pub does not match the current key. Restore the matching pair before rotation")
		}
		next := ed25519.NewKeyFromSeed(seed)
		defer clear(next)
		data, err = prev.Rotate(next)
		if err != nil {
			return err
		}
		defer clear(data)
	}
	if old == nil {
		err = privatefile.WriteExclusive(path, data)
	} else {
		err = replaceFile(path, old, data)
	}
	if err != nil {
		return err
	}
	// Never publish a new pin before its private key is available. On an
	// ordinary write failure restore the previous key, respecting local edits.
	if before == nil {
		err = create(root, map[string]string{publicKeyPath: string(pin)})
	} else {
		err = replaceFile(pinPath, before, pin)
	}
	if err != nil {
		if old != nil {
			return errors.Join(err, replaceFile(path, data, old))
		}
		if _, changed := unchanged(path, data); changed != nil {
			return errors.Join(err, changed)
		}
		return errors.Join(err, os.Remove(path))
	}
	return nil
}
