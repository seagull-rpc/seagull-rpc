//go:build !aix && !darwin && !dragonfly && !freebsd && !linux && !netbsd && !openbsd && !solaris

package privatefile

import (
	"errors"
	"os"
)

// Windows file privacy is governed by inherited ACLs, not Unix mode bits.
// The containing directory should be restricted to the server account.
func privateMode(os.FileMode) bool { return true }
func openKeyNoFollow(path string) (*os.File, error) {
	before, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	if before.Mode()&os.ModeSymlink != 0 || !before.Mode().IsRegular() {
		return nil, errors.New("privatefile: invalid key")
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	after, err := f.Stat()
	if err != nil || !os.SameFile(before, after) {
		f.Close()
		if err != nil {
			return nil, err
		}
		return nil, errors.New("privatefile: key changed during open")
	}
	return f, nil
}
