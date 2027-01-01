// Package clientgen discovers application templates separately from the
// rpcgen.Language drivers that generate the RPC methods for each client.
package clientgen

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"

	"github.com/seagull-rpc/seagull-rpc/internal/genconfig"
)

type Module struct {
	SDKVersion      string `json:"-"` // Empty for a local frontend checkout.
	ID              string `json:"-"`
	Dir             string `json:"-"`
	source          fs.FS
	frontendSources map[string]fs.FS
	Name            string            `json:"name"`
	Language        string            `json:"language"`
	Description     string            `json:"description"`
	Default         bool              `json:"default"`
	Usage           string            `json:"usage"`
	Requires        map[string]string `json:"requires"`
	Frontend        *Frontend         `json:"frontend"`
}

// Frontend optionally includes a shared template tree supplied by the
// external driver. A standalone module only needs its own client/ directory.
type Frontend struct {
	Templates []string       `json:"templates"`
	Workspace string         `json:"workspace,omitempty"`
	To        string         `json:"to"`
	Options   map[string]any `json:"options"`
}

type Catalog struct {
	Modules         []Module
	byName          map[string]int
	frontendSources map[string]fs.FS
}

var skillName = regexp.MustCompile(`^[a-z0-9]+(-[a-z0-9]+)*$`)
var id = regexp.MustCompile(`^[a-z][a-z0-9_-]*$`)

func validPath(name string) bool {
	return fs.ValidPath(name) && !strings.ContainsAny(name, `\:`) && filepath.IsLocal(filepath.FromSlash(name))
}

func readModule(dir, name string) (Module, error) {
	var m Module
	path := filepath.Join(dir, name, "client.json")
	if info, err := os.Lstat(path); err != nil {
		return m, err
	} else if !info.Mode().IsRegular() {
		return m, fmt.Errorf("%s: expected a regular file", path)
	}
	b, err := os.ReadFile(path)
	if err != nil {
		return m, err
	}
	return decodeModule(name, filepath.Dir(path), path, b)
}

func decodeModule(name, dir, path string, b []byte) (Module, error) {
	var m Module
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&m); err != nil {
		return m, fmt.Errorf("%s: %w", path, err)
	}
	if !json.Valid(b) || !id.MatchString(name) || !genconfig.ValidClientName(m.Name) || !id.MatchString(m.Language) {
		return m, fmt.Errorf("%s: check the generator ID, name, and language", path)
	}
	if f := m.Frontend; f != nil {
		if f.Workspace != "" && (!validPath(f.Workspace) || f.Workspace == ".") || !validPath(f.To) || len(f.Templates) == 0 || slices.ContainsFunc(f.Templates, func(v string) bool { return !validPath(v) || v == "." }) {
			return m, fmt.Errorf("%s: invalid frontend path", path)
		}
	}
	for dep, version := range m.Requires {
		if !validPath(dep) || dep == "." || strings.ContainsAny(dep, "@= \t\r\n") || !strings.HasPrefix(version, "v") || strings.ContainsAny(version, "@= \t\r\n") {
			return m, fmt.Errorf("%s: invalid dependency %s", path, dep)
		}
	}
	m.ID, m.Dir = name, dir
	return m, nil
}

// Discover reads one directory per generator. Never silently shadow a
// toolkit's identifier or a client name with a user-supplied template.
func Discover(dirs ...string) (Catalog, error) {
	var c Catalog
	for _, dir := range dirs {
		if err := c.AddDirectory(dir); err != nil {
			return c, err
		}
	}
	return c, nil
}

func (c *Catalog) add(m Module) error {
	if c.byName == nil {
		c.byName = make(map[string]int)
	}
	for _, key := range []string{m.ID, m.Name} {
		if i, exists := c.byName[key]; exists {
			return fmt.Errorf("name %q is used by %s and %s", key, c.Modules[i].Dir, m.Dir)
		}
	}
	c.byName[m.ID] = len(c.Modules)
	c.byName[m.Name] = len(c.Modules)
	c.Modules = append(c.Modules, m)
	return nil
}

// AddTemplates adds the standard embedded catalog without extracting it to disk.
func (c *Catalog) AddTemplates(source fs.FS, legacyRoot string) error {
	entries, err := fs.ReadDir(source, ".")
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if !entry.IsDir() {
			return fmt.Errorf("template catalog expects a directory at %s", entry.Name())
		}
		item, err := fs.Sub(source, entry.Name())
		if err != nil {
			return err
		}
		if err = c.addTemplate(entry.Name(), item, legacyRoot); err != nil {
			return err
		}
	}
	return nil
}

func (c *Catalog) addTemplate(id string, source fs.FS, legacyRoot string) error {
	data, err := fs.ReadFile(source, "client.json")
	if err != nil {
		return err
	}
	label := "embedded:" + id
	m, err := decodeModule(id, label, label+"/client.json", data)
	if err != nil {
		return err
	}
	m.source = source
	if legacyRoot != "" {
		path := filepath.Join(legacyRoot, id)
		if info, statErr := os.Lstat(path); statErr == nil {
			index, found := c.byName[id]
			if !info.IsDir() || !found || c.Modules[index].Dir != path {
				return fmt.Errorf("%s: expected a standard client directory with client.json", path)
			}
			legacy := c.Modules[index]
			if legacy.Name != m.Name || legacy.Language != m.Language {
				return fmt.Errorf("%s: standard client must have name %q and language %q", path, m.Name, m.Language)
			}
			// The selected framework still owns this template.
			m = legacy
		} else if !errors.Is(statErr, fs.ErrNotExist) {
			return statErr
		}
	}
	if m.source != nil {
		if err := c.add(m); err != nil {
			return err
		}
	}
	if c.frontendSources == nil {
		c.frontendSources = make(map[string]fs.FS)
	}
	c.frontendSources["frontend/"+id] = source
	return nil
}

// AddDirectory applies the same collision rules to a file-based catalog.
func (c *Catalog) AddDirectory(dir string) error {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		name := entry.Name()
		if !entry.IsDir() || strings.HasPrefix(name, ".") || strings.HasPrefix(name, "_") {
			continue
		}
		m, err := readModule(dir, name)
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			return err
		}
		if err = c.add(m); err != nil {
			return err
		}
	}
	return nil
}

func (c Catalog) Lookup(key string) (Module, error) {
	if i, ok := c.byName[key]; ok {
		module := c.Modules[i]
		module.frontendSources = c.frontendSources
		return module, nil
	}
	return Module{}, fmt.Errorf("unknown generator %q, run seagull generators to list available generators", key)
}

func (c Catalog) Select(list string) ([]Module, error) {
	var keys []string
	if list != "" {
		keys = strings.Split(list, ",")
	} else {
		for _, m := range c.Modules {
			if m.Default {
				keys = append(keys, m.ID)
			}
		}
	}
	if len(keys) == 0 {
		return nil, errors.New("set --clients to a list of generators")
	}
	var result []Module
	for _, key := range keys {
		m, err := c.Lookup(strings.TrimSpace(key))
		if err != nil {
			return nil, err
		}
		if slices.ContainsFunc(result, func(prev Module) bool { return prev.Name == m.Name }) {
			return nil, fmt.Errorf("duplicate client %s", m.Name)
		}
		result = append(result, m)
	}
	return result, nil
}
