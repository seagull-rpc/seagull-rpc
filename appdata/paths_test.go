package appdata

import (
	"os"
	"path/filepath"
	"testing"
)

func TestBinariesShareDirectory(t *testing.T) {
	root := t.TempDir()
	bin := filepath.Join(root, "bin")
	want := filepath.Join(root, ".seagull")
	// Files left by a previous run from bin must not shadow the application keys.
	if err := os.MkdirAll(filepath.Join(bin, ".seagull"), 0700); err != nil {
		t.Fatal(err)
	}
	for _, cwd := range []string{root, bin, t.TempDir()} {
		t.Chdir(cwd)
		for _, name := range []string{"seagull-server", "seagull-desktop"} {
			got := defaultDir(filepath.Join(bin, name))
			if got != want {
				t.Fatalf("%s from %s: got %s, want %s", name, cwd, got, want)
			}
		}
	}
}

func TestGoRunUsesProjectWorkingDirectory(t *testing.T) {
	if got := defaultDir(filepath.Join(t.TempDir(), "main")); got != ".seagull" {
		t.Fatalf("go run: %s", got)
	}
}
