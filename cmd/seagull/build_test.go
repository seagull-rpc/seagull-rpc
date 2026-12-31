package main

import (
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestBuildOwnedOutputs(t *testing.T) {
	// The generated fixture has no VCS metadata. Ignore any checkout or
	// sandbox marker above the system temporary directory.
	t.Setenv("GOFLAGS", "-buildvcs=false")
	root := t.TempDir()
	write := func(name, content string) {
		t.Helper()
		path := filepath.Join(root, name)
		if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(content), 0644); err != nil {
			t.Fatal(err)
		}
	}
	write("go.mod", "module example.org/test\n\ngo 1.24\n")
	write("cmd/server/main.go", "package main\nfunc main() {}\n")
	write("cmd/nodes/chat/main.go", "package main\nfunc main() {}\n")
	write("cmd/nodes/video/main.go", "package main\nfunc main() {}\n")
	write("seagull/rpcgen.json", `{"generated":"../internal/generated"}`)
	plan := func(profiles ...string) {
		nodes := make([]map[string]any, 0, len(profiles))
		for _, name := range profiles {
			nodes = append(nodes, map[string]any{"name": name, "services": []string{"Demo"}})
		}
		raw, err := json.Marshal(map[string]any{"nodes": nodes})
		if err != nil {
			t.Fatal(err)
		}
		write("internal/generated/dependencies.json", string(raw))
	}
	exists := func(name string, want bool) {
		t.Helper()
		_, err := os.Stat(filepath.Join(root, "bin", name))
		if (err == nil) != want {
			t.Fatalf("%s: %v", name, err)
		}
	}
	plan("chat")
	if err := build(root, "example.org/test"); err != nil {
		t.Fatal(err)
	}
	exists("seagull-server", true)
	exists("seagull-node-chat", true)
	if out, err := exec.Command(filepath.Join(root, "bin", "seagull-node-chat")).CombinedOutput(); err != nil {
		t.Fatalf("execute node: %v: %s", err, out)
	}
	// Direct go builds of the same application server remain supported.
	cmd := exec.Command("go", "build", "-o", filepath.Join(root, "bin", "seagull-server"), "./cmd/server")
	cmd.Dir = root
	cmd.Env = append(os.Environ(), "GOWORK=off")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("direct server build: %v: %s", err, out)
	}
	if err := build(root, "example.org/test"); err != nil {
		t.Fatal(err)
	}
	// A later failure must not publish an incompatible server or a partial set.
	hashServer := func() string {
		t.Helper()
		sum, err := fileHash(filepath.Join(root, "bin", "seagull-server"))
		if err != nil {
			t.Fatal(err)
		}
		return sum
	}
	prior := hashServer()
	write("cmd/server/main.go", "package main\nfunc main(){println(42)}\n")
	write("cmd/nodes/video/main.go", "package main\nfunc main(){invalid()}\n")
	plan("chat", "video")
	if err := build(root, "example.org/test"); err == nil {
		t.Fatal("broken node compiled")
	}
	if hashServer() != prior {
		t.Fatal("published a new server despite a broken node")
	}
	exists("seagull-node-video", false)
	write("cmd/nodes/video/main.go", "package main\nfunc main() {}\n")
	// A changed binary belongs to the user even after its profile is removed.
	write("bin/seagull-node-chat", "user data")
	plan("video")
	if err := build(root, "example.org/test"); err != nil {
		t.Fatal(err)
	}
	exists("seagull-node-chat", true)
	exists("seagull-node-video", true)
	if got := read(t, root, "bin/seagull-node-chat"); got != "user data" {
		t.Fatalf("user file changed: %q", got)
	}
	plan()
	if err := build(root, "example.org/test"); err != nil {
		t.Fatal(err)
	}
	exists("seagull-node-video", false)
	plan("chat")
	prior = hashServer()
	write("cmd/server/main.go", "package main\nfunc main(){println(43)}\n")
	if err := build(root, "example.org/test"); err == nil {
		t.Fatal("overwrote unowned file")
	}
	if hashServer() != prior {
		t.Fatal("updated the server before checking node filenames")
	}
	plan("video")
	abs, err := json.Marshal(map[string]string{"generated": filepath.Join(root, "internal", "generated")})
	if err != nil {
		t.Fatal(err)
	}
	write("seagull/rpcgen.json", string(abs))
	if err := build(root, "example.org/test"); err != nil {
		t.Fatal(err)
	}
	exists("seagull-node-video", true)

}

func TestBuildCLIProfiles(t *testing.T) {
	t.Setenv("GOFLAGS", "-buildvcs=false")
	if testing.Short() {
		t.Skip("builds an isolated consumer module")
	}
	framework, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	root := filepath.Join(t.TempDir(), "project")
	if err := newProject(root, map[string]string{"module": "example.org/profiletest", "framework": framework, "go-only": "true"}); err != nil {
		t.Fatal(err)
	}
	runCLI := func(args ...string) {
		t.Helper()
		cmd := exec.Command("go", append([]string{"tool", "seagull"}, args...)...)
		cmd.Dir = root
		cmd.Env = append(os.Environ(), "GOWORK=off")
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("go tool seagull %v: %v\n%s", args, err, out)
		}
	}
	runCLI("service", "Notes", "--clients", "native")
	runCLI("service", "Other", "--clients", "native")
	runCLI("contract", "Notes", "Echo", "--public")
	runCLI("contract", "Other", "Echo", "--public")
	service := filepath.Join(root, "internal/service")
	embed := func(name, fields string) {
		t.Helper()
		path := filepath.Join(service, strings.ToLower(name)+".go")
		b, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		source := strings.Replace(string(b), "type "+name+" struct{}", "type "+name+" struct { "+fields+" }", 1)
		if source == string(b) {
			t.Fatalf("missing scaffold type %s", name)
		}
		if err := os.WriteFile(path, []byte(source), 0644); err != nil {
			t.Fatal(err)
		}
	}
	setNodes := func(declarations string) {
		t.Helper()
		s := "package service\n"
		if declarations != "" {
			s += `import "github.com/v-grabko1999/seagull-rpc/rpc"` + "\n"
		}
		s += "type NotesNode struct{}\ntype OtherNode struct{}\ntype Both struct{}\n" + declarations
		if err := os.WriteFile(filepath.Join(service, "nodes.go"), []byte(s), 0644); err != nil {
			t.Fatal(err)
		}
	}
	assertBinary := func(name string, want bool) {
		t.Helper()
		_, err := os.Stat(filepath.Join(root, "bin", name))
		if (err == nil) != want {
			t.Fatalf("%s: %v", name, err)
		}
	}
	// No server or worker should accept a runtime service list. A timeout
	// guards against accidentally leaving a listening process after a regression.
	rejectLegacyFlags := func(name string) {
		t.Helper()
		for _, flag := range []string{"-workers", "-nodes", "-services", "-db"} {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			cmd := exec.CommandContext(ctx, filepath.Join(root, "bin", name), flag, "1")
			cmd.Dir = root
			out, err := cmd.CombinedOutput()
			cancel()
			if err == nil || !strings.Contains(string(out), "flag provided but not defined: "+flag) {
				t.Fatalf("%s %s: %v: %s", name, flag, err, out)
			}
		}
	}
	runCLI("build")
	assertBinary("seagull-server", true)
	rejectLegacyFlags("seagull-server")
	embed("Notes", "NotesNode; Both")
	embed("Other", "OtherNode; Both")
	setNodes("")
	runCLI("build")
	setNodes(`var _ = rpc.NewNode[NotesNode]("notes")`)
	runCLI("build")
	assertBinary("seagull-node-notes", true)
	// A profile can register only Notes yet still link every service via a
	// reflected factory. Inspect the artifact as well as its runtime flags.
	symbols, err := exec.Command("go", "tool", "nm", filepath.Join(root, "bin", "seagull-node-notes")).Output()
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(symbols), "internal/generated/server.BuildNodeNotes") ||
		strings.Contains(string(symbols), "internal/service.(*Other).") ||
		strings.Contains(string(symbols), "internal/service.(*Factory).Other") {
		t.Fatal("expected the Notes builder without the Other service in the node executable")
	}
	rejectLegacyFlags("seagull-server")
	rejectLegacyFlags("seagull-node-notes")
	setNodes(`var _ = rpc.NewNode[NotesNode]("notes-v2")`)
	runCLI("build")
	assertBinary("seagull-node-notes", false)
	assertBinary("seagull-node-notes-v2", true)
	if _, err := os.Stat(filepath.Join(root, "cmd/nodes/notes/main.go")); !os.IsNotExist(err) {
		t.Fatalf("stale entrypoint after rename: %v", err)
	}
	setNodes(`var _ = rpc.NewNode[Both]("both")
var _ = rpc.NewNode[OtherNode]("other")`)
	runCLI("build")
	assertBinary("seagull-node-notes", false)
	assertBinary("seagull-node-notes-v2", false)
	assertBinary("seagull-node-both", true)
	assertBinary("seagull-node-other", true)
	runCLI("build")
	setNodes("")
	runCLI("build")
	assertBinary("seagull-node-both", false)
	assertBinary("seagull-node-other", false)
}

func TestBuildRecoversPendingPublication(t *testing.T) {
	t.Setenv("GOFLAGS", "-buildvcs=false")
	root := t.TempDir()
	write := func(name, value string) {
		t.Helper()
		path := filepath.Join(root, name)
		if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(value), 0644); err != nil {
			t.Fatal(err)
		}
	}
	write("go.mod", "module example.org/recovery\n\ngo 1.24\n")
	write("seagull/rpcgen.json", `{"generated":"../internal/generated"}`)
	write("internal/generated/dependencies.json", `{"nodes":[{"name":"chat","services":["Demo"]}]}`)
	write("cmd/server/main.go", "package main\nfunc main() {}\n")
	write("cmd/nodes/chat/main.go", "package main\nfunc main() {}\n")
	if err := build(root, "example.org/recovery"); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(root, "bin", "seagull-node-chat")
	old, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	oldHash, err := fileHash(path)
	if err != nil {
		t.Fatal(err)
	}
	write("cmd/nodes/chat/main.go", "package main\nfunc main(){println(42)}\n")
	staged := filepath.Join(root, "new-node")
	if err := goCmd(root, "build", "-o", staged, "./cmd/nodes/chat"); err != nil {
		t.Fatal(err)
	}
	fresh, err := os.ReadFile(staged)
	if err != nil {
		t.Fatal(err)
	}
	newHash, err := fileHash(staged)
	if err != nil {
		t.Fatal(err)
	}
	if oldHash == newHash {
		t.Fatal("fixture binaries are equal")
	}
	manifestPath := filepath.Join(root, "bin", ".seagull-build.json")
	raw, err := os.ReadFile(manifestPath)
	if err != nil {
		t.Fatal(err)
	}
	var original buildManifest
	if err := json.Unmarshal(raw, &original); err != nil {
		t.Fatal(err)
	}
	// Fail the manifest commit after the node binary has been renamed.
	writes := 0
	err = buildWithManifest(root, "example.org/recovery", func(path string, m buildManifest) error {
		writes++
		if writes == 4 {
			return os.ErrPermission
		}
		return saveManifest(path, m)
	})
	if err == nil || writes != 4 {
		t.Fatalf("injected commit: %v (%d writes)", err, writes)
	}
	if hash, _ := fileHash(path); hash != newHash {
		t.Fatal("node was not published before injected failure")
	}
	if err := build(root, "example.org/recovery"); err != nil {
		t.Fatalf("recover injected failure: %v", err)
	}
	for _, tc := range []struct {
		name    string
		content []byte
		fail    bool
		missing bool
	}{{"before rename", old, false, false}, {"after rename", fresh, false, false}, {"user edit", []byte("user data"), true, false}, {"new output interrupted", nil, false, true}} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.missing {
				if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
					t.Fatal(err)
				}
			} else if err := os.WriteFile(path, tc.content, 0755); err != nil {
				t.Fatal(err)
			}
			m := buildManifest{Files: map[string]string{}, Pending: map[string]string{"seagull-node-chat": newHash}}
			for name, hash := range original.Files {
				m.Files[name] = hash
			}
			m.Files["seagull-node-chat"] = oldHash
			if tc.missing {
				delete(m.Files, "seagull-node-chat")
			}
			if err := saveManifest(manifestPath, m); err != nil {
				t.Fatal(err)
			}
			err := build(root, "example.org/recovery")
			if (err != nil) != tc.fail {
				t.Fatalf("build: %v", err)
			}
			if tc.fail {
				got, _ := os.ReadFile(path)
				if string(got) != "user data" {
					t.Fatal("overwrote user data")
				}
				return
			}
			b, err := os.ReadFile(manifestPath)
			if err != nil {
				t.Fatal(err)
			}
			var result buildManifest
			if err := json.Unmarshal(b, &result); err != nil {
				t.Fatal(err)
			}
			hash, err := fileHash(path)
			if err != nil || result.Files["seagull-node-chat"] != hash || len(result.Pending) != 0 {
				t.Fatalf("manifest mismatch: %v %+v", err, result)
			}
		})
	}
}
