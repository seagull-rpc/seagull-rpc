package service

import (
	"flag"

	"example.org/project/internal/modules/label"
)

// The generated executable must use these application-provided dependencies.
// A zero value can neither open Notes nor report the expected process label.
type Factory struct {
	newLabel func(string, int) *label.Module
	source   string
}

func NewFactory(profile string) *Factory {
	if profile == "" {
		profile = "server"
	}
	return &Factory{newLabel: label.New, source: profile}
}

func (f *Factory) NodeFlags(flags *flag.FlagSet) {
	flags.StringVar(&f.source, "source", f.source, "label prefix")
}
