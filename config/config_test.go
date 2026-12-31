package config_test

import (
	"errors"
	"io/fs"
	"strings"
	"testing"
	"testing/fstest"

	"github.com/v-grabko1999/seagull-rpc/config"
)

type settings struct {
	Mode  string `json:"mode" ini:"mode"`
	Queue struct {
		Limit   int  `json:"limit" ini:"limit"`
		Enabled bool `json:"enabled" ini:"enabled"`
	} `json:"queue" ini:"queue"`
}

func TestLoadSettings(t *testing.T) {
	files := fstest.MapFS{
		"chat/app.json": {Data: []byte(`{"mode":"user","queue":{"limit":8,"enabled":true}}`)},
		"chat/app.ini":  {Data: []byte("mode=user\n[queue]\nlimit=8\nenabled=true\n")},
	}
	for name := range files {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			got, err := config.Load[settings](files, name)
			if err != nil || got.Mode != "user" || got.Queue.Limit != 8 || !got.Queue.Enabled {
				t.Fatal(got, err)
			}
		})
	}
}

func TestLoadErrors(t *testing.T) {
	files := fstest.MapFS{
		"bad.ini":             {Data: []byte("mode=user\n[queue]\nlimit=oops")},
		"missing-bracket.ini": {Data: []byte("[queue\nlimit=8")},
		"bad.json":            {Data: []byte(`{"mode":"user","queue":{"limit":"oops"}}`)},
		"extra.json":          {Data: []byte(`{}{}`)},
		"unknown.conf":        {Data: []byte("mode=guest")},
	}
	for name := range files {
		got, err := config.Load[settings](files, name)
		if err == nil || !strings.Contains(err.Error(), name) || got != (settings{}) {
			t.Errorf("%s: got partial settings %+v, err %v", name, got, err)
		}
	}
	if _, err := config.Load[[]int](files, "bad.ini"); err == nil {
		t.Fatal("accepted non-struct INI target")
	}
	if _, err := config.Load[settings](files, "missing.json"); !errors.Is(err, fs.ErrNotExist) {
		t.Fatal(err)
	}
	for _, name := range []string{"/app.ini", "../app.ini", "config/../app.json", "."} {
		if _, err := config.Load[settings](files, name); !errors.Is(err, fs.ErrInvalid) {
			t.Fatal(name, err)
		}
	}
}

func TestLoadReturnsFreshValues(t *testing.T) {
	files := fstest.MapFS{"array.json": {Data: []byte(`["a"]`)}}
	first, err := config.Load[[]string](files, "array.json")
	if err != nil {
		t.Fatal(err)
	}
	first[0] = "b"
	second, err := config.Load[[]string](files, "array.json")
	if err != nil || second[0] != "a" {
		t.Fatal(second, err)
	}
}
