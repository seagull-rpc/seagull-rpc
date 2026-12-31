// Package drivercontrol reserves Seagull protocol operations for the framework.
package drivercontrol

import (
	"errors"
	"strings"
)

const (
	Root   = "_seagull.control."
	Prefix = Root + "driver."
)

// Key restricts protocol hooks to packages inside the module. Drivers receive
// channel.Controls for their own namespace.
type Key struct{ _ private }

type private struct{}

// CheckMethod rejects protocol operations before acquiring a peer route.
func CheckMethod(name string) error {
	if name == "" || strings.HasPrefix(name, Root) {
		return errors.New("rpc: invalid application method")
	}
	return nil
}
