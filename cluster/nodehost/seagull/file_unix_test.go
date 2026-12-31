//go:build aix || darwin || dragonfly || freebsd || linux || netbsd || openbsd || solaris

package seagull

import (
	"crypto/ed25519"
	"os"
	"path/filepath"
	"testing"

	"github.com/v-grabko1999/seagull-rpc/cluster/nodehost"
)

func TestOpenRejectsUnsafePathsWithoutChangingModes(t *testing.T) {
	parent := t.TempDir()
	profiles := nodehost.Profiles{"chat": {"Chat"}}
	publicDir := filepath.Join(parent, "public")
	if err := os.Mkdir(publicDir, 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(publicDir, 0755); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(publicDir, profiles); err == nil {
		t.Fatal("accepted non-private authority dir")
	}
	info, err := os.Stat(publicDir)
	if err != nil || info.Mode().Perm() != 0755 {
		t.Fatalf("changed directory mode: %v %v", info, err)
	}
	dir := filepath.Join(parent, "private")
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	_, key, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	keyPath := filepath.Join(dir, "server.key")
	if err = os.WriteFile(keyPath, key, 0644); err != nil {
		t.Fatal(err)
	}
	if err = os.Chmod(keyPath, 0644); err != nil {
		t.Fatal(err)
	}
	if _, err = Open(dir, profiles); err == nil {
		t.Fatal("accepted public key file")
	}
	info, err = os.Stat(keyPath)
	if err != nil || info.Mode().Perm() != 0644 {
		t.Fatalf("changed key mode: %v %v", info, err)
	}
	if err = os.Remove(keyPath); err != nil {
		t.Fatal(err)
	}
	target := filepath.Join(parent, "target")
	if err = os.WriteFile(target, key, 0600); err != nil {
		t.Fatal(err)
	}
	if err = os.Symlink(target, keyPath); err != nil {
		t.Fatal(err)
	}
	if _, err = Open(dir, profiles); err == nil {
		t.Fatal("followed key symlink")
	}
	link := filepath.Join(parent, "authority-link")
	if err = os.Symlink(dir, link); err != nil {
		t.Fatal(err)
	}
	if _, err = Open(link, profiles); err == nil {
		t.Fatal("followed directory symlink")
	}
}
