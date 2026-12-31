// Package config reads application-defined settings from an embedded or other
// read-only file system. It has no process-wide state or environment overrides.
package config

import (
	"encoding/json"
	"fmt"
	"io/fs"
	"path"
	"reflect"
	"strings"

	"gopkg.in/ini.v1"
)

// Load decodes one JSON or INI file. For INI, T must be a struct, with a
// nested struct per named section. Use json and ini tags to share a schema.
// Each call returns an independent value. Validation belongs to the application.
func Load[T any](files fs.FS, name string) (T, error) {
	var zero, value T
	if !fs.ValidPath(name) || name == "." {
		return zero, &fs.PathError{Op: "load", Path: name, Err: fs.ErrInvalid}
	}
	data, err := fs.ReadFile(files, name)
	if err != nil {
		return zero, fmt.Errorf("config %q: %w", name, err)
	}
	switch strings.ToLower(path.Ext(name)) {
	case ".json":
		err = json.Unmarshal(data, &value)
	case ".ini":
		if reflect.TypeFor[T]().Kind() != reflect.Struct {
			return zero, fmt.Errorf("config %q: INI requires a struct", name)
		}
		err = ini.StrictMapTo(&value, data)
	default:
		return zero, fmt.Errorf("config %q: expected .json or .ini", name)
	}
	if err != nil {
		return zero, fmt.Errorf("config %q: %w", name, err)
	}
	return value, nil
}
