package main

import (
	"crypto/sha256"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestInstallBrowserWithExistingDependency(t *testing.T) {
	if testing.Short() {
		t.Skip("builds an isolated consumer")
	}
	framework, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	driver := filepath.Join(filepath.Dir(framework), "seagull-rpc-ts")
	root := filepath.Join(t.TempDir(), "consumer")
	if err := newProject(root, map[string]string{"module": "example.org/browser-test", "framework": framework, "go-only": "true"}); err != nil {
		t.Fatal(err)
	}
	if err := goCmd(root, "mod", "edit", "-replace=github.com/v-grabko1999/seagull-rpc-ts="+driver); err != nil {
		t.Fatal(err)
	}
	if err := goCmd(root, "get", "github.com/v-grabko1999/seagull-rpc-ts/driver@v0.0.0"); err != nil {
		t.Fatal(err)
	}
	if err := installGenerator(root, "example.org/browser-test", "web", map[string]string{"generator": "pwa", "driver": driver}); err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(filepath.Join(root, "cmd/rpcgen/browser.go"))
	if err != nil || !strings.Contains(string(b), "driver.TypeScript{}") {
		t.Fatalf("registration: %v %s", err, b)
	}
	if _, err := os.Stat(filepath.Join(root, "clients/apps/web/src/generated/api.gen.ts")); err != nil {
		t.Fatal(err)
	}
	if err := generate(root); err != nil {
		t.Fatal(err)
	}

	// Registration is application code; aliases, conditions and helpers
	// are valid. An installed TS driver must not be added twice.
	custom := `package main
import d "github.com/v-grabko1999/seagull-rpc-ts/driver"
func init() { if install() { drivers=append(drivers, d.TypeScript{}) } }
func install() bool { return true }
`
	if err := os.WriteFile(filepath.Join(root, "cmd/rpcgen/browser.go"), []byte(custom), 0644); err != nil {
		t.Fatal(err)
	}
	files := map[string]string{}
	for _, lang := range []string{"typescript", "javascript"} {
		if err := planBrowserRegistration(root, lang, files); err != nil {
			t.Fatal(err)
		}
	}
	body := files["cmd/rpcgen/browser_javascript.go"]
	if len(files) != 1 || strings.Contains(body, "TypeScript") || !strings.Contains(body, "driver.JavaScript{}") {
		t.Fatalf("wrong driver plan: %v", files)
	}
	if err := create(root, files); err != nil {
		t.Fatal(err)
	}
	out, err := goOutput(root, "tool", "rpcgen", "-languages")
	if err != nil || strings.TrimSpace(string(out)) != `["go","javascript","typescript"]` {
		t.Fatalf("drivers %s: %v", out, err)
	}
	if read(t, root, "cmd/rpcgen/browser.go") != custom {
		t.Fatal("replaced custom driver registration")
	}
}

// The standard new project already contains its PWA server entrypoint.
func TestSecondPWAReportsSharedEntrypoint(t *testing.T) {
	if testing.Short() {
		t.Skip("builds an isolated consumer")
	}
	framework, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	driver := filepath.Join(filepath.Dir(framework), "seagull-rpc-ts")
	root := filepath.Join(t.TempDir(), "consumer")
	if err := newProject(root, map[string]string{"module": "example.org/second-pwa", "framework": framework, "driver": driver, "clients": "pwa,wails3"}); err != nil {
		t.Fatal(err)
	}
	// A second PWA would own the same server entrypoint. Reject it before
	// touching existing files or creating the second client's directories.
	snapshot := func() map[string]string {
		t.Helper()
		out := map[string]string{}
		err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			rel, err := filepath.Rel(root, path)
			if err != nil {
				return err
			}
			if rel == ".seagull" {
				return filepath.SkipDir
			}
			if entry.IsDir() {
				out[rel] = "directory"
				return nil
			}
			data, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			sum := sha256.Sum256(data)
			out[rel] = string(sum[:])
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		return out
	}
	previousTree := snapshot()
	paths := []string{"go.mod", "go.sum", "seagull/clients.json", "cmd/server/web_ui.go", "cmd/rpcgen/browser.go", "internal/generated/.rpcgen-files.json", "clients/apps/pwa/src/generated/api.gen.ts"}
	before := make(map[string]string, len(paths))
	for _, path := range paths {
		before[path] = read(t, root, path)
	}
	err = installGenerator(root, "example.org/second-pwa", "second", map[string]string{"generator": "pwa", "driver": driver})
	if err == nil || !strings.Contains(err.Error(), "shared entry point cmd/server/web_ui.go") || !strings.Contains(err.Error(), "go tool seagull client second --lang typescript") {
		t.Fatalf("unclear PWA conflict: %v", err)
	}
	if after := snapshot(); !maps.Equal(previousTree, after) {
		t.Fatal("rejection changed project files or directories")
	}
	err = installGenerator(root, "example.org/second-pwa", "pwa", map[string]string{"generator": "pwa", "driver": driver})
	if err == nil || !strings.Contains(err.Error(), "cmd/server/web_ui.go") || strings.Contains(err.Error(), "--lang typescript") {
		t.Fatalf("error for existing client: %v", err)
	}
	if after := snapshot(); !maps.Equal(previousTree, after) {
		t.Fatal("reinstall changed project files or directories")
	}
	for _, path := range paths {
		if read(t, root, path) != before[path] {
			t.Fatalf("error changed %s", path)
		}
	}
	for _, path := range []string{"clients/apps/second", ".agents/skills/seagull-client-second"} {
		if _, err := os.Lstat(filepath.Join(root, path)); !os.IsNotExist(err) {
			t.Fatalf("left %s: %v", path, err)
		}
	}
	if err := changeClients(root, "example.org/second-pwa", "client", []string{"second"}, map[string]string{"lang": "typescript"}); err != nil {
		t.Fatal("additional API:", err)
	}
	if _, err := os.Stat(filepath.Join(root, "clients/apps/second/src/generated/api.gen.ts")); err != nil {
		t.Fatal("additional API not generated:", err)
	}

}
