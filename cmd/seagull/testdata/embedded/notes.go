package service

import (
	"context"
	"errors"

	"example.org/project/internal/modules/label"
	"example.org/project/seagull"
)

type Shared struct{}
type Notes struct {
	Shared
	format *label.Module
}

type options struct {
	Prefix string `json:"prefix"`
}
type limits struct {
	Output struct {
		Copies int `ini:"copies"`
	} `ini:"output"`
}

func (f *Factory) Notes(context.Context) (*Notes, error) {
	if f.newLabel == nil {
		return nil, errors.New("missing module constructor")
	}
	settings, err := seagull.Load[options]("app.json")
	if err != nil {
		return nil, err
	}
	limit, err := seagull.Load[limits]("limits.ini")
	if err != nil {
		return nil, err
	}
	return &Notes{format: f.newLabel(f.source+"-"+settings.Prefix, limit.Output.Copies)}, nil
}
