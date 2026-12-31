// Package roles validates role names for the CLI, rpcgen, and server.
package roles

import (
	"fmt"
	"regexp"
	"strings"
)

var name = regexp.MustCompile(`^[a-zA-Z][a-zA-Z0-9_.-]{0,63}$`)

func Valid(s string) bool { return name.MatchString(s) }

func Parse(list string) ([]string, error) {
	names := strings.Split(list, ",")
	seen := make(map[string]bool, len(names))
	for i, part := range names {
		key := strings.TrimSpace(part)
		if !Valid(key) {
			return nil, fmt.Errorf("invalid role name %q", key)
		}
		if seen[key] {
			return nil, fmt.Errorf("duplicate role %q", key)
		}
		names[i], seen[key] = key, true
	}
	return names, nil
}
