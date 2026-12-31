package rpcgen

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestOutputPreflight(t *testing.T) {
	saved := cfg
	defer func() { cfg = saved }()
	root := t.TempDir()
	cfg = config{moduleDir: root, Generated: filepath.Join(root, "generated")}
	if err := os.MkdirAll(cfg.Generated, 0755); err != nil {
		t.Fatal(err)
	}
	target := func(name string) string { return filepath.Join(cfg.Generated, name) }
	write := func(name, src string) {
		t.Helper()
		if err := os.WriteFile(target(name), []byte(src), 0644); err != nil {
			t.Fatal(err)
		}
	}
	files := []File{
		{target("x.go"), []byte(header + "package generated\n")},
		{target("dependencies.json"), []byte(`{"services":[],"nodes":[]}`)},
		{target("driver.js"), []byte("export const version = 1\n")},
	}
	write("x.go", "package user\n")
	if _, err := prepareOutputs(files); err == nil || !strings.Contains(err.Error(), "x.go") {
		t.Fatalf("unowned code: %v", err)
	}
	write("x.go", header+"package generated\n\nconst Old=2\n")
	if _, err := prepareOutputs(files); err == nil || !strings.Contains(err.Error(), "x.go") {
		t.Fatalf("generated header without ledger was trusted: %v", err)
	}
	write("x.go", string(files[0].Data))
	write("dependencies.json", `{"my":"data"}`)
	if _, err := prepareOutputs(files); err == nil || !strings.Contains(err.Error(), "dependencies.json") {
		t.Fatalf("unowned graph: %v", err)
	}
	write("dependencies.json", `[{"name":"Chat","type":"example.Chat","dependencies":[]}]`)
	if _, err := prepareOutputs(files); err == nil || !strings.Contains(err.Error(), "dependencies.json") {
		t.Fatalf("adopted an unowned old graph: %v", err)
	}
	write("dependencies.json", string(files[1].Data))
	plan, err := prepareOutputs(files)
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range plan {
		if err := f.apply(); err != nil {
			t.Fatal(err)
		}
	}
	if p, err := prepareOutputs(files); err != nil || len(p) != 0 {
		t.Fatalf("not idempotent: %v, %v", p, err)
	}
	ledger, err := os.ReadFile(target(".rpcgen-files.json"))
	if err != nil || bytes.Contains(ledger, []byte(root)) {
		t.Fatalf("machine-specific ledger: %v", err)
	}
	// RPC drivers can legitimately change their bundled, unmarked assets.
	files[2].Data = []byte("export const version = 2\n")
	if p, err := prepareOutputs(files); err != nil || len(p) != 3 {
		t.Fatalf("driver upgrade: %v, %v", p, err)
	}
	write("driver.js", "user data")
	if _, err := prepareOutputs(files); err == nil || !strings.Contains(err.Error(), "driver.js") {
		t.Fatalf("changed driver: %v", err)
	}
	if _, err := prepareOutputs(append(files[:1:1], files[0])); err == nil || !strings.Contains(err.Error(), "duplicate") {
		t.Fatalf("duplicate output: %v", err)
	}
	if err := os.Symlink(target("driver.js"), target("link.js")); err == nil {
		if _, err := prepareOutputs([]File{{target("link.js"), []byte("user data")}}); err == nil {
			t.Fatal("followed an output symlink")
		}
	}
	write(".rpcgen-files.json", "{}")
	if _, err := prepareOutputs(files); err == nil || !strings.Contains(err.Error(), "ledger") {
		t.Fatalf("invalid ledger: %v", err)
	}
}

func TestClientRemovalOnlyDeletesOwnedGeneratedFiles(t *testing.T) {
	saved := cfg
	defer func() { cfg = saved }()
	root := t.TempDir()
	cfg = config{moduleDir: root, Generated: filepath.Join(root, "internal", "generated"), ClientsDir: filepath.Join(root, "clients", "apps")}
	goFile := filepath.Join(cfg.Generated, "clients", "old", "api_gen.go")
	jsDir := filepath.Join(cfg.ClientsDir, "old", "src", "generated")
	jsFile := filepath.Join(jsDir, "api.gen.js")
	edited := filepath.Join(jsDir, "runtime.js")
	neighbour := filepath.Join(jsDir, "notes.txt")
	outside := filepath.Join(cfg.ClientsDir, "old", "main.go")
	active := filepath.Join(cfg.Generated, "clients", "other", "api_gen.go")
	code := []byte(header + "package client\n")
	files := []File{{goFile, code}, {jsFile, []byte(header + "export const n=42\n")}, {edited, []byte(header + "export const v=1\n")}, {neighbour, []byte("my notes")}, {outside, code}, {active, code}}
	plan, err := prepareOutputs(files)
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range plan {
		if err := f.apply(); err != nil {
			t.Fatal(err)
		}
	}
	if err = os.WriteFile(edited, []byte(header+"// local edit\n"), 0644); err != nil {
		t.Fatal(err)
	}
	plan, err = prepareOutputs(files[len(files)-1:])
	var stale []string
	for _, change := range plan {
		if change.remove {
			stale = append(stale, change.file.Path)
		}
	}
	if err != nil || len(stale) != 2 || stale[0] != jsFile || stale[1] != goFile {
		t.Fatal(err, stale)
	}
	if err = os.Rename(jsDir, jsDir+".real"); err != nil {
		t.Fatal(err)
	}
	if err = os.Symlink(jsDir+".real", jsDir); err == nil {
		if _, err = prepareOutputs(files[len(files)-1:]); err == nil {
			t.Fatal("accepted symlink for stale client")
		}
	}
}

func TestPublicationRecoversAtEveryBoundary(t *testing.T) {
	saved := cfg
	defer func() { cfg = saved }()
	newTree := func(t *testing.T) {
		root := t.TempDir()
		cfg = config{moduleDir: root, Generated: filepath.Join(root, "generated"), ClientsDir: filepath.Join(root, "clients")}
	}
	plan := func(t *testing.T, version string) []outputChange {
		t.Helper()
		files := []File{
			{filepath.Join(cfg.Generated, "driver.js"), []byte("export const version = " + version)},
			{filepath.Join(cfg.Generated, "dependencies.json"), []byte("[" + version + "]")},
			{filepath.Join(cfg.Generated, "clients", "client"+version, "api_gen.go"), []byte(header + "package api\n")},
		}
		changes, err := prepareOutputs(files)
		if err != nil {
			t.Fatal(err)
		}
		return changes
	}
	apply := func(t *testing.T, changes []outputChange) {
		t.Helper()
		for _, op := range changes {
			if err := op.apply(); err != nil {
				t.Fatal(err)
			}
		}
	}
	newTree(t)
	apply(t, plan(t, "1"))
	steps := len(plan(t, "2"))
	if steps != 6 {
		t.Fatalf("expected intent, three files, removal and final ledger; got %d", steps)
	}
	for boundary := 0; boundary <= steps; boundary++ {
		t.Run(fmt.Sprint(boundary), func(t *testing.T) {
			newTree(t)
			apply(t, plan(t, "1"))
			apply(t, plan(t, "2")[:boundary])
			// Resume with changed inputs instead of rerunning an obsolete plan.
			apply(t, plan(t, "3"))
			if changes := plan(t, "3"); len(changes) > 0 {
				t.Fatal("generation was not idempotent")
			}
			for _, old := range []string{"client1", "client2"} {
				if _, err := os.Stat(filepath.Join(cfg.Generated, "clients", old, "api_gen.go")); !os.IsNotExist(err) {
					t.Fatalf("%s left after recovery: %v", old, err)
				}
			}
		})
	}
	for index := range steps {
		t.Run(fmt.Sprintf("rollback-%d", index), func(t *testing.T) {
			newTree(t)
			apply(t, plan(t, "1"))
			changes := plan(t, "2")
			// A stale precondition deterministically interrupts publication
			// before this exact operation without depending on Unix permissions.
			changes[index].before = []byte("unexpected content")
			if err := publishOutputs(changes); err == nil {
				t.Fatal("accepted stale precondition")
			}
			if changes := plan(t, "1"); len(changes) != 0 {
				t.Fatal("previous generation was not fully restored")
			}
			if _, err := os.Stat(filepath.Join(cfg.Generated, "clients", "client2", "api_gen.go")); !os.IsNotExist(err) {
				t.Fatalf("new client remained after rollback: %v", err)
			}
		})
	}
	t.Run("preserve empty directory on rollback", func(t *testing.T) {
		newTree(t)
		apply(t, plan(t, "1"))
		dir := filepath.Join(cfg.Generated, "clients", "client2")
		if err := os.Mkdir(dir, 0700); err != nil {
			t.Fatal(err)
		}
		before, err := os.Stat(dir)
		if err != nil {
			t.Fatal(err)
		}
		p := plan(t, "2")
		p[len(p)-1].before = []byte("unexpected content")
		if err := publishOutputs(p); err == nil {
			t.Fatal("expected failure at the last step")
		}
		after, err := os.Stat(dir)
		if err != nil || !os.SameFile(before, after) {
			t.Fatal("lost original directory during rollback", err)
		}
	})
	t.Run("edit during rollback", func(t *testing.T) {
		newTree(t)
		apply(t, plan(t, "1"))
		changes := plan(t, "2")
		apply(t, changes[:2])
		op := changes[1]
		if err := os.WriteFile(op.file.Path, []byte("hand edited"), 0644); err != nil {
			t.Fatal(err)
		}
		if err := op.undo(); err == nil {
			t.Fatal("rollback ignored a concurrent edit")
		}
		if data, err := os.ReadFile(op.file.Path); err != nil || string(data) != "hand edited" {
			t.Fatal("rollback lost a concurrent edit", err)
		}
	})
	t.Run("edit between planning and writing", func(t *testing.T) {
		newTree(t)
		apply(t, plan(t, "1"))
		p := plan(t, "2")
		apply(t, p[:1])
		path := p[1].file.Path
		if err := os.WriteFile(path, []byte("manual edit"), 0644); err != nil {
			t.Fatal(err)
		}
		if err := p[1].apply(); err == nil {
			t.Fatal("overwrote a concurrent edit")
		}
		if _, err := prepareOutputs([]File{{path, []byte("new output")}}); err == nil {
			t.Fatal("the ledger adopted edited content")
		}
		if data, err := os.ReadFile(path); err != nil || string(data) != "manual edit" {
			t.Fatal(err, string(data))
		}
	})
}
