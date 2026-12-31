// Package genconfig owns the client allowlists shared by the CLI and rpcgen.
// They control which APIs are built, never which RPC calls are authorized.
package genconfig

import (
	"bytes"
	"encoding/json"
	"fmt"
	"go/ast"
	"go/token"
	"os"
	"slices"
	"strings"
)

type Config struct {
	Clients  map[string]string   `json:"clients"`
	Services map[string][]string `json:"services"`
	Methods  map[string][]string `json:"methods"`
}

// ValidClientName is shared by policy validation and client scaffolding.
func ValidClientName(name string) bool {
	return token.IsIdentifier(name) && name != "main" && name != "_" && name != "none" && name != "inherit" && strings.ToLower(name) == name
}

func Load(path string) (Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return Config{}, err
	}
	return Parse(path, data)
}

// Parse lets the CLI validate the exact bytes it will restore on failure.
func Parse(path string, data []byte) (Config, error) {
	var c Config
	d := json.NewDecoder(bytes.NewReader(data))
	d.DisallowUnknownFields()
	if err := d.Decode(&c); err != nil {
		return c, err
	}
	if !json.Valid(data) || c.Clients == nil || c.Services == nil || c.Methods == nil {
		return c, fmt.Errorf("%s: clients, services, and methods are required", path)
	}

	for name := range c.Clients {
		if !ValidClientName(name) {
			return c, fmt.Errorf("invalid client name %q", name)
		}
	}
	for name, list := range c.Services {
		if strings.Contains(name, ".") {
			return c, fmt.Errorf("expected a service name, got %s", name)
		}
		if err := c.Set(name, list); err != nil {
			return c, err
		}
	}
	for key, list := range c.Methods {
		if !strings.Contains(key, ".") {
			return c, fmt.Errorf("expected Service.Method, got %s", key)
		}
		if err := c.Set(key, list); err != nil {
			return c, err
		}
	}
	return c, nil
}

func (c Config) Set(key string, list []string) error {
	parts := strings.Split(key, ".")
	if len(parts) > 2 {
		return fmt.Errorf("invalid name %q", key)
	}
	for _, p := range parts {
		if !token.IsIdentifier(p) || !ast.IsExported(p) {
			return fmt.Errorf("invalid name %q", p)
		}
	}
	if list == nil {
		return fmt.Errorf("%s: expected a list of clients", key)
	}
	for i, name := range list {
		if _, ok := c.Clients[name]; !ok {
			return fmt.Errorf("%s: unknown client %q", key, name)
		}
		if slices.Contains(list[:i], name) {
			return fmt.Errorf("%s: duplicate client %q", key, name)
		}
	}
	if len(parts) == 1 {
		c.Services[key] = list
	} else {
		c.Methods[key] = list
	}
	return nil
}

func (c Config) Targets(key string) []string {
	if names, ok := c.Methods[key]; ok {
		return names
	}
	service, _, _ := strings.Cut(key, ".")
	return c.Services[service]
}

// Remove drops one client from all rules. An explicit empty method rule must
// stay empty: deleting it would silently grant access to the service list.
func (c Config) Remove(name string) error {
	if _, ok := c.Clients[name]; !ok {
		return fmt.Errorf("unknown client %q", name)
	}
	delete(c.Clients, name)
	for _, rules := range []map[string][]string{c.Services, c.Methods} {
		for key, list := range rules {
			rules[key] = slices.DeleteFunc(list, func(s string) bool { return s == name })
		}
	}
	return nil
}
