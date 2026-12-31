package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/v-grabko1999/seagull-rpc/internal/genconfig"
)

func changeClients(root, mod, command string, names []string, opts map[string]string) error {
	path := filepath.Join(root, "seagull/clients.json")
	before, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	cfg, err := genconfig.Parse(path, before)
	if err != nil {
		return err
	}
	key := strings.Join(names, ".")
	value := opts["clients"]
	switch {
	case command == "client" && opts["remove"] != "":
		if err := cfg.Remove(key); err != nil {
			return err
		}
	case command == "client":
		if _, ok := cfg.Clients[key]; ok {
			return fmt.Errorf("client %s already exists", key)
		}
		cfg.Clients[key] = opts["lang"]
	case value == "inherit":
		if !strings.Contains(key, ".") {
			return errors.New("inherit applies only to methods")
		}
		service, _, _ := strings.Cut(key, ".")
		if _, ok := cfg.Services[service]; !ok {
			return fmt.Errorf("missing rule for %s", service)
		}
		if command == "clients" {
			if _, ok := cfg.Methods[key]; !ok {
				return fmt.Errorf("%s: method has no separate rule", key)
			}
		}
		delete(cfg.Methods, key)
	case value == "":
		if command != "contract" || cfg.Services[names[0]] == nil {
			return fmt.Errorf("%s: set --clients to a list of clients or none", key)
		}
	default:
		list := strings.Split(value, ",")
		if value == "none" {
			list = []string{}
		}
		if err := cfg.Set(key, list); err != nil {
			return err
		}
	}
	after := before
	if value != "" || command == "client" {
		data, err := json.MarshalIndent(cfg, "", "  ")
		if err != nil {
			return err
		}
		after = append(data, '\n')
	}
	var files map[string]string
	if command == "service" || command == "contract" {
		files, err = planAdd(root, mod, names, opts)
		if err != nil {
			return err
		}
		if err = create(root, files); err != nil {
			return err
		}
	}
	changed := !bytes.Equal(before, after)
	if changed {
		if err = replaceFile(path, before, after); err != nil {
			return errors.Join(err, removeCreated(root, files))
		}
	}
	if err = generate(root); err != nil {
		if changed {
			err = errors.Join(err, replaceFile(path, after, before))
		}
		return errors.Join(err, removeCreated(root, files))
	}
	return nil
}

// A failing external generator can run while the developer edits a file.
// Leave edited files in place and report them instead of silently reverting.
func unchanged(path string, expected []byte) (os.FileMode, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return 0, err
	}
	if !info.Mode().IsRegular() {
		return 0, fmt.Errorf("%s: expected a regular file", path)
	}
	current, err := os.ReadFile(path)
	if err != nil {
		return 0, err
	}
	if !bytes.Equal(current, expected) {
		return 0, fmt.Errorf("%s: contents changed during execution, keeping your edits", path)
	}
	return info.Mode().Perm(), nil
}

func removeCreated(root string, files map[string]string) error {
	var failures error
	for name, src := range files {
		path := filepath.Join(root, name)
		_, err := unchanged(path, []byte(src))
		if err == nil {
			err = os.Remove(path)
		}
		if !os.IsNotExist(err) {
			failures = errors.Join(failures, err)
		}
	}
	return failures
}

func replaceFile(path string, expected, next []byte) error {
	f, err := os.CreateTemp(filepath.Dir(path), ".seagull-replace-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	_, err = f.Write(next)
	if err = errors.Join(err, f.Close()); err != nil {
		return err
	}
	permissions, err := unchanged(path, expected)
	if err != nil {
		return err
	}
	if err = os.Chmod(f.Name(), permissions); err != nil {
		return err
	}
	return os.Rename(f.Name(), path)
}
