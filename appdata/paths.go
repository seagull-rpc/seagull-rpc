// Package appdata locates per-deployment state outside embedded build inputs.
package appdata

import (
	"os"
	"path/filepath"
)

// DefaultDir uses the directory alongside bin/ even when the launcher changes
// its working directory. Run development binaries (go run) from the project root.
func DefaultDir() string {
	exe, _ := os.Executable()
	return defaultDir(exe)
}

func defaultDir(exe string) string {
	bin := filepath.Dir(exe)
	if filepath.Base(bin) == "bin" {
		return filepath.Join(filepath.Dir(bin), ".seagull")
	}
	return ".seagull"
}
