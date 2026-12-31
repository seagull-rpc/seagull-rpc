package main

import (
	"crypto/sha256"
	"debug/buildinfo"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
)

var profileName = regexp.MustCompile(`^[a-z][a-z0-9]*(-[a-z0-9]+)*$`)

// The manifest records content hashes, so files replaced or edited by a user
// are never removed as stale build products.
type buildManifest struct {
	Files   map[string]string `json:"files"`
	Pending map[string]string `json:"pending,omitempty"`
}

func fileHash(path string) (string, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return "", err
	}
	if !info.Mode().IsRegular() {
		return "", fmt.Errorf("%s: not a regular file", path)
	}
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	if _, err = io.Copy(h, f); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func saveManifest(path string, m buildManifest) error {
	data, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		return err
	}
	f, err := os.CreateTemp(filepath.Dir(path), ".seagull-manifest-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if _, err = f.Write(append(data, '\n')); err != nil {
		f.Close()
		return err
	}
	if err = f.Close(); err != nil {
		return err
	}
	return os.Rename(f.Name(), path)
}

func build(root, module string) error {
	return buildWithManifest(root, module, saveManifest)
}

func buildWithManifest(root, module string, save func(string, buildManifest) error) error {
	configDir := filepath.Join(root, "seagull")
	data, err := os.ReadFile(filepath.Join(configDir, "rpcgen.json"))
	if err != nil {
		return err
	}
	var cfg struct {
		Generated string `json:"generated"`
	}
	if err = json.Unmarshal(data, &cfg); err != nil {
		return err
	}
	if cfg.Generated == "" {
		return fmt.Errorf("missing generated directory in seagull/rpcgen.json")
	}
	if !filepath.IsAbs(cfg.Generated) {
		cfg.Generated = filepath.Join(configDir, cfg.Generated)
	}
	// rpcgen resolves profiles from typed declarations. Consume only its
	// resulting plan, never directory names or a second list of services.
	plan, err := os.ReadFile(filepath.Join(cfg.Generated, "dependencies.json"))
	if err != nil {
		return fmt.Errorf("read generated build plan: %w", err)
	}
	var generated struct {
		Nodes []struct {
			Name     string   `json:"name"`
			Services []string `json:"services"`
		} `json:"nodes"`
	}
	if json.Unmarshal(plan, &generated) != nil || generated.Nodes == nil {
		return fmt.Errorf("invalid generated build plan in dependencies.json")
	}
	names := make([]string, 0, len(generated.Nodes))
	seen := map[string]bool{}
	for _, node := range generated.Nodes {
		name := node.Name
		if len(name) > 63 || !profileName.MatchString(name) || seen[name] || len(node.Services) == 0 {
			return fmt.Errorf("invalid or duplicate profile %q in dependencies.json", name)
		}
		seen[name] = true
		names = append(names, name)
	}
	sort.Strings(names)
	bin := filepath.Join(root, "bin")
	if err = os.MkdirAll(bin, 0755); err != nil {
		return err
	}
	if info, err := os.Lstat(bin); err != nil {
		return err
	} else if !info.IsDir() {
		return fmt.Errorf("%s: expected a regular directory", bin)
	}
	manifestPath := filepath.Join(bin, ".seagull-build.json")
	manifest := buildManifest{Files: map[string]string{}}
	if info, statErr := os.Lstat(manifestPath); statErr == nil {
		if !info.Mode().IsRegular() {
			return fmt.Errorf("%s: not a regular file", manifestPath)
		}
		raw, readErr := os.ReadFile(manifestPath)
		if readErr != nil {
			return readErr
		}
		if err = json.Unmarshal(raw, &manifest); err != nil || manifest.Files == nil {
			return fmt.Errorf("invalid manifest %s", manifestPath)
		}
	} else if !os.IsNotExist(statErr) {
		return statErr
	}
	// Never trust a manifest path to address files outside the bin directory.
	for name := range manifest.Pending {
		if _, ok := manifest.Files[name]; !ok {
			manifest.Files[name] = ""
		}
	}
	for name := range manifest.Files {
		if name != "seagull-server" && (!strings.HasPrefix(name, "seagull-node-") || !profileName.MatchString(strings.TrimPrefix(name, "seagull-node-")) || len(strings.TrimPrefix(name, "seagull-node-")) > 63) {
			return fmt.Errorf("invalid manifest entry %q", name)
		}
	}
	// A pending hash was persisted before publication. Accept only the old
	// owned bytes or the intended new bytes; any third value belongs to the user.
	for name, pending := range manifest.Pending {
		hash, hashErr := fileHash(filepath.Join(bin, name))
		if hashErr != nil && !os.IsNotExist(hashErr) {
			return hashErr
		}
		if os.IsNotExist(hashErr) {
			delete(manifest.Files, name)
		} else if hash == pending {
			manifest.Files[name] = hash
		}
	}
	manifest.Pending = nil
	wanted := map[string]string{"seagull-server": "./cmd/server"}
	ordered := []string{"seagull-server"}
	for _, name := range names {
		target := "seagull-node-" + name
		ordered = append(ordered, target)
		wanted[target] = "./cmd/nodes/" + name
	}
	// Check every destination before spending time on builds or updating bin.
	before := make(map[string]string, len(ordered))
	for _, name := range ordered {
		dest := filepath.Join(bin, name)
		hash, hashErr := fileHash(dest)
		if hashErr != nil && !os.IsNotExist(hashErr) {
			return hashErr
		}
		if hashErr == nil {
			before[name] = hash
		}
		if hashErr == nil && manifest.Files[name] != hash {
			// A developer may have built this same server directly with go build.
			info, infoErr := buildinfo.ReadFile(dest)
			if name != "seagull-server" || infoErr != nil || info.Path != module+"/cmd/server" {
				return fmt.Errorf("refusing to overwrite user file %s", dest)
			}
		}
	}
	// Keep the previous complete set if any profile fails to compile.
	stage, err := os.MkdirTemp(bin, ".seagull-build-*")
	if err != nil {
		return err
	}
	defer os.RemoveAll(stage)
	for _, name := range ordered {
		if err = goCmd(root, "build", "-o", filepath.Join(stage, name), wanted[name]); err != nil {
			return err
		}
	}
	for _, name := range ordered {
		tempPath := filepath.Join(stage, name)
		hash, err := fileHash(tempPath)
		if err != nil {
			return err
		}
		manifest.Pending = map[string]string{name: hash}
		if err = save(manifestPath, manifest); err != nil {
			return err
		}
		current, statErr := fileHash(filepath.Join(bin, name))
		if statErr != nil && !os.IsNotExist(statErr) {
			return statErr
		}
		if current != before[name] {
			return fmt.Errorf("%s: file changed during build", filepath.Join(bin, name))
		}
		if err = os.Rename(tempPath, filepath.Join(bin, name)); err != nil {
			return err
		}
		manifest.Files[name] = hash
		manifest.Pending = nil
		if err = save(manifestPath, manifest); err != nil {
			return err
		}
	}
	stale := make([]string, 0)
	for name := range manifest.Files {
		if _, ok := wanted[name]; !ok {
			stale = append(stale, name)
		}
	}
	sort.Strings(stale)
	for _, name := range stale {
		path := filepath.Join(bin, name)
		hash, err := fileHash(path)
		if err != nil && !os.IsNotExist(err) {
			return err
		}
		if err == nil && hash == manifest.Files[name] {
			if err = os.Remove(path); err != nil {
				return err
			}
		}
		delete(manifest.Files, name)
		if err = save(manifestPath, manifest); err != nil {
			return err
		}
	}
	return nil
}
