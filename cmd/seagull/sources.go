package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"strings"

	"golang.org/x/mod/modfile"
	"golang.org/x/mod/module"

	"github.com/v-grabko1999/seagull-rpc/internal/clientgen"
)

const (
	frameworkModule = "github.com/v-grabko1999/seagull-rpc"
	sdkModule       = "github.com/v-grabko1999/seagull-rpc-ts"
	localVersion    = "v0.0.0"
)

type moduleSource struct {
	dir     string
	version string // Empty for a local checkout.
}

func (s moduleSource) edits(root, path string) ([]string, error) {
	if s.version != "" {
		return []string{"-require=" + path + "@" + s.version}, nil
	}
	dir, err := clientgen.RelativePath(root, s.dir)
	if err != nil {
		return nil, err
	}
	return []string{"-require=" + path + "@" + localVersion, "-replace=" + path + "=" + dir}, nil
}

func installedVersion(info *debug.BuildInfo) string {
	if info == nil || info.Main.Path != frameworkModule || info.Main.Replace != nil {
		return ""
	}
	for _, setting := range info.Settings {
		if setting.Key == "vcs" {
			return "" // A build from a checkout can carry its Git tag.
		}
	}
	version := info.Main.Version
	// go install ...@main records the exact revision as a pseudo-version.
	// The framework and SDK live in separate repositories.
	if version == "" || version == localVersion || strings.Contains(version, "+") || module.CanonicalVersion(version) != version ||
		module.Check(frameworkModule, version) != nil {
		return ""
	}
	return version
}

func frameworkSource(root, provided string) (moduleSource, error) {
	if provided == "" {
		info, _ := debug.ReadBuildInfo()
		if version := installedVersion(info); version != "" {
			return downloadModule(frameworkModule, version)
		}
	}
	_, source, _, _ := runtime.Caller(0)
	executable, _ := os.Executable()
	candidates := []string{
		filepath.Join(root, "..", "seagull-rpc"),
		".",
		filepath.Join(filepath.Dir(executable), ".."),
		filepath.Join(filepath.Dir(source), "../.."),
	}
	if provided != "" {
		candidates = []string{provided}
	}
	for _, dir := range candidates {
		abs, err := filepath.Abs(dir)
		// Build metadata may expose a module-cache directory for the source.
		// A cache location is never an implicit local replacement.
		if err != nil || provided == "" && strings.HasPrefix(filepath.Base(abs), "seagull-rpc@") {
			continue
		}
		data, err := os.ReadFile(filepath.Join(abs, "go.mod"))
		if err == nil && modfile.ModulePath(data) == frameworkModule {
			return moduleSource{dir: abs}, nil
		}
	}
	return moduleSource{}, errors.New("set --framework to the seagull-rpc directory")
}

func sdkSource(framework moduleSource, provided string) (moduleSource, error) {
	if provided != "" {
		dir, err := filepath.Abs(provided)
		return moduleSource{dir: dir}, err
	}
	if framework.version != "" && !module.IsPseudoVersion(framework.version) {
		return downloadModule(sdkModule, framework.version)
	}
	if framework.version == "" {
		sibling := filepath.Join(filepath.Dir(framework.dir), "seagull-rpc-ts")
		if _, err := os.Stat(sibling); err == nil {
			return moduleSource{dir: sibling}, nil
		} else if !errors.Is(err, os.ErrNotExist) {
			return moduleSource{}, err
		}
	}
	return moduleSource{}, errors.New("set --driver to a seagull-rpc-ts checkout or use --go-only for a native project")
}

type moduleInfo struct {
	Path    string
	Version string
	Dir     string
	Replace *moduleInfo
}

func projectModule(root, path string) (moduleSource, error) {
	output, err := goOutput(root, "list", "-m", "-json", path)
	if err != nil {
		return moduleSource{}, err
	}
	var found moduleInfo
	if err = json.Unmarshal(output, &found); err != nil {
		return moduleSource{}, err
	}
	if found.Replace != nil {
		found = *found.Replace
	}
	if found.Dir != "" {
		return moduleSource{dir: found.Dir, version: found.Version}, nil
	}
	if found.Version == "" {
		return moduleSource{}, fmt.Errorf("module directory not found for %s", path)
	}
	return downloadModule(found.Path, found.Version)
}

func downloadModule(path, version string) (moduleSource, error) {
	if version == "" || module.CanonicalVersion(version) != version || module.Check(path, version) != nil {
		return moduleSource{}, fmt.Errorf("module %s requires an exact version, got %q", path, version)
	}
	// go mod download may write sums to its current module, so resolve the
	// templates in a temporary module outside the application's transaction.
	dir, err := os.MkdirTemp("", "seagull-download-*")
	if err != nil {
		return moduleSource{}, err
	}
	defer os.RemoveAll(dir)
	if err := os.WriteFile(filepath.Join(dir, "go.mod"), []byte("module example.invalid/seagull-download\n"), 0600); err != nil {
		return moduleSource{}, err
	}
	output, err := goOutput(dir, "mod", "download", "-json", path+"@"+version)
	if err != nil {
		return moduleSource{}, err
	}
	var found moduleInfo
	if err = json.Unmarshal(output, &found); err != nil {
		return moduleSource{}, err
	}
	if found.Path != path || found.Version != version || found.Dir == "" {
		return moduleSource{}, fmt.Errorf("module directory not found for %s@%s", path, version)
	}
	return moduleSource{dir: found.Dir, version: version}, nil
}
