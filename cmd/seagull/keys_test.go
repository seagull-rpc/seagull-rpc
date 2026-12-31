package main

import (
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/v-grabko1999/seagull-rpc/appdata"
)

func checkServerKey(t *testing.T, root string) (seed, pin string) {
	t.Helper()
	dir := filepath.Join(root, ".seagull")
	path := filepath.Join(dir, appdata.ServerKeyFile)
	if runtime.GOOS != "windows" {
		for name, perm := range map[string]os.FileMode{dir: 0700, path: 0600} {
			if info, err := os.Lstat(name); err != nil || info.Mode().Perm() != perm {
				t.Fatalf("expected %o on %s, got %v %v", perm, name, info, err)
			}
		}
	}
	pin = read(t, root, publicKeyPath)
	pub, err := appdata.ParseServerPublicKey(pin)
	if err != nil {
		t.Fatal(err)
	}
	key, err := appdata.LoadServerKey(dir, pub)
	if err != nil {
		t.Fatal(err)
	}
	return string(key.Key.Seed()), pin
}

func makeKeyProject(t *testing.T) string {
	t.Helper()
	root := t.TempDir()
	seed, pin, err := newServerKey()
	if err != nil {
		t.Fatal(err)
	}
	if err := installServerKey(root, seed); err != nil {
		t.Fatal(err)
	}
	if err := create(root, map[string]string{publicKeyPath: string(pin)}); err != nil {
		t.Fatal(err)
	}
	return root
}

func TestKeyRotation(t *testing.T) {
	for _, args := range [][]string{{"key"}, {"key", "unknown"}, {"key", "rotate", "again"}, {"key", "rotate", "--force"}} {
		if err := run(args); err == nil || !strings.Contains(err.Error(), "key rotate") && !strings.Contains(err.Error(), "option") {
			t.Fatalf("invalid arguments %q: %v", args, err)
		}
	}
	root, other := makeKeyProject(t), makeKeyProject(t)
	seed, pin := checkServerKey(t, root)
	if second, pub := checkServerKey(t, other); second == seed || pin == pub {
		t.Fatal("different applications shared an identity")
	}
	dir := filepath.Join(root, ".seagull")
	path := filepath.Join(dir, appdata.ServerKeyFile)
	lock := filepath.Join(dir, ".rpc-key.lock")
	if err := os.Mkdir(lock, 0700); err != nil {
		t.Fatal(err)
	}
	if err := changeServerKey(root, keyRotate); err == nil {
		t.Fatal("concurrent key rotation ignored")
	}
	if next, pub := checkServerKey(t, root); next != seed || pub != pin {
		t.Fatal("failed rotation changed the pair")
	}
	if err := os.Remove(lock); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(dir); err != nil {
		t.Fatal(err)
	}
	pub, err := appdata.ParseServerPublicKey(pin)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := appdata.LoadServerKey(dir, pub); err == nil {
		t.Fatal("missing private key was silently replaced")
	}
	if _, err := os.Stat(dir); !os.IsNotExist(err) {
		t.Fatal("key loader modified the filesystem")
	}
	if err := changeServerKey(root, keyRotate); err == nil {
		t.Fatal("planned rotation must require the current private key")
	}
	if err := changeServerKey(root, keyReset); err != nil {
		t.Fatal(err)
	}
	if next, pub := checkServerKey(t, root); next == seed || pub == pin {
		t.Fatal("explicit reset did not provision a public-only clone")
	}
	if _, err := appdata.LoadServerKey(dir, pub); err == nil {
		t.Fatal("stale server accepted the new private key")
	}
}

func TestKeyFilesFailClosed(t *testing.T) {
	for _, name := range []string{"public", "private", "public-link", "private-link", "dir-link", "settings-link"} {
		t.Run(name, func(t *testing.T) {
			root := makeKeyProject(t)
			pub, err := appdata.ParseServerPublicKey(read(t, root, publicKeyPath))
			if err != nil {
				t.Fatal(err)
			}
			dir := filepath.Join(root, ".seagull")
			keyPath := filepath.Join(dir, appdata.ServerKeyFile)
			pinPath := filepath.Join(root, publicKeyPath)
			path := map[string]string{"public": pinPath, "private": keyPath, "public-link": pinPath, "private-link": keyPath, "dir-link": dir, "settings-link": filepath.Dir(pinPath)}[name]
			if strings.HasSuffix(name, "-link") {
				if runtime.GOOS == "windows" {
					t.Skip("symlink permissions")
				}
				if err := os.Rename(path, path+".real"); err != nil {
					t.Fatal(err)
				}
				if err := os.Symlink(path+".real", path); err != nil {
					t.Fatal(err)
				}
			} else if err := os.WriteFile(path, []byte("invalid"), 0600); err != nil {
				t.Fatal(err)
			}
			seed, pin := read(t, root, ".seagull/rpc.key"), read(t, root, publicKeyPath)
			if err := changeServerKey(root, keyRotate); err == nil {
				t.Fatal("overwrote invalid input")
			}
			if read(t, root, ".seagull/rpc.key") != seed || read(t, root, publicKeyPath) != pin {
				t.Fatal("rejection changed files")
			}
			if strings.HasPrefix(name, "private") || name == "dir-link" {
				if _, err := appdata.LoadServerKey(dir, pub); err == nil {
					t.Fatal("accepted unsafe private key")
				}
			}
		})
	}
}

func TestRotateRollsBackWhenPublicDirectoryIsReadOnly(t *testing.T) {
	if runtime.GOOS == "windows" || os.Geteuid() == 0 {
		t.Skip("requires unprivileged Unix permissions")
	}
	root := makeKeyProject(t)
	seed, pin := checkServerKey(t, root)
	settings := filepath.Join(root, "seagull")
	if err := os.Chmod(settings, 0500); err != nil {
		t.Fatal(err)
	}
	defer os.Chmod(settings, 0700)
	if err := changeServerKey(root, keyRotate); err == nil {
		t.Fatal("published to a read-only directory")
	}
	if next, pub := checkServerKey(t, root); next != seed || pub != pin {
		t.Fatal("write failure damaged the previous pair")
	}
	path := filepath.Join(root, ".seagull", appdata.ServerKeyFile)
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if err := changeServerKey(root, keyReset); err == nil {
		t.Fatal("published to a read-only directory during first provisioning")
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatal("failure left a new private key", err)
	}
}

func TestRotateRejectsPublicPermissions(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Unix permission bits")
	}
	root := makeKeyProject(t)
	seed, pin := checkServerKey(t, root)
	dir := filepath.Join(root, ".seagull")
	path := filepath.Join(dir, appdata.ServerKeyFile)
	pub, err := appdata.ParseServerPublicKey(pin)
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{path, dir} {
		before, err := os.Stat(name)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(name, before.Mode().Perm()|0044); err != nil {
			t.Fatal(err)
		}
		if _, err := appdata.LoadServerKey(dir, pub); err == nil {
			t.Fatal("used non-private key or directory", name)
		}
		if err := changeServerKey(root, keyRotate); err == nil {
			t.Fatal("rotated with non-private key or directory", name)
		}
		if err := os.Chmod(name, before.Mode().Perm()); err != nil {
			t.Fatal(err)
		}
		if next, loaded := checkServerKey(t, root); next != seed || loaded != pin {
			t.Fatal("failed rotation changed key material")
		}
	}
}

func TestKeyResetProvisionsExistingProject(t *testing.T) {
	root := t.TempDir()
	if err := os.Mkdir(filepath.Join(root, "seagull"), 0755); err != nil {
		t.Fatal(err)
	}
	if err := changeServerKey(root, keyRotate); err == nil {
		t.Fatal("rotation silently provisioned keys")
	}
	if err := changeServerKey(root, keyReset); err != nil {
		t.Fatal(err)
	}
	seed, pin := checkServerKey(t, root)
	if err := os.Remove(filepath.Join(root, publicKeyPath)); err != nil {
		t.Fatal(err)
	}
	if err := changeServerKey(root, keyReset); err != nil {
		t.Fatal(err)
	}
	if next, public := checkServerKey(t, root); next == seed || public == pin {
		t.Fatal("reset reused an old key")
	}
}

func TestKeyInitCreatesOnlyMissingPair(t *testing.T) {
	for _, missing := range []string{"", publicKeyPath, filepath.Join(".seagull", appdata.ServerKeyFile)} {
		t.Run("missing "+missing, func(t *testing.T) {
			root := t.TempDir()
			if err := os.Mkdir(filepath.Join(root, "seagull"), 0755); err != nil {
				t.Fatal(err)
			}
			if err := changeServerKey(root, keyInit); err != nil {
				t.Fatal(err)
			}
			seed, pin := checkServerKey(t, root)
			if missing != "" {
				if err := os.Remove(filepath.Join(root, missing)); err != nil {
					t.Fatal(err)
				}
			}
			if err := changeServerKey(root, keyInit); err == nil {
				t.Fatal("reinitialized existing identity")
			}
			for name, want := range map[string]string{publicKeyPath: pin, filepath.Join(".seagull", appdata.ServerKeyFile): seed} {
				got, err := os.ReadFile(filepath.Join(root, name))
				if name == missing {
					if !os.IsNotExist(err) {
						t.Fatalf("%s was unexpectedly restored", name)
					}
				} else if err != nil || string(got) != want {
					t.Fatalf("%s changed", name)
				}
			}
		})
	}
}
