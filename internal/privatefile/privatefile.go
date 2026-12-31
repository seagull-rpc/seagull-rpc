// Package privatefile handles server-only files shared by the CLI and RPC runtimes.
package privatefile

import (
	"errors"
	"io"
	"os"
	"path/filepath"
)

// CheckDir checks existing permissions. It never makes a public directory private.
func CheckDir(dir string) error {
	info, err := os.Lstat(dir)
	if err != nil {
		return err
	}
	if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 || !privateMode(info.Mode()) {
		return errors.New("expected a private directory (0700) without symbolic links")
	}
	return nil
}

// WriteExclusive publishes a complete private file without overwriting an existing path.
func WriteExclusive(path string, data []byte) error {
	// Stage in the destination directory so the exclusive link publishes a
	// complete file and cannot replace an existing file or symlink.
	f, err := os.CreateTemp(filepath.Dir(path), ".seagull-key-*")
	if err != nil {
		return err
	}
	tmp := f.Name()
	defer os.Remove(tmp)
	_, err = f.Write(data)
	if err == nil {
		err = f.Sync()
	}
	err = errors.Join(err, f.Close())
	if err != nil {
		return err
	}
	return os.Link(tmp, path)
}

// Read rejects symlinks, special files, public permissions and oversized inputs.
func Read(path string, size int) ([]byte, error) {
	return ReadRange(path, size, size)
}

// ReadRange applies the same checks to variable-length identity files.
func ReadRange(path string, minSize, maxSize int) ([]byte, error) {
	f, err := openKeyNoFollow(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() || !privateMode(info.Mode()) {
		return nil, errors.New("key must be a private regular file (0600)")
	}
	data, err := io.ReadAll(io.LimitReader(f, int64(maxSize)+1))
	if err != nil {
		return nil, err
	}
	if len(data) < minSize || len(data) > maxSize {
		clear(data)
		return nil, errors.New("invalid key length")
	}
	return data, nil
}
