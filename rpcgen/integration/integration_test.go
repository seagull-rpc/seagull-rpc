package integration

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

func TestGeneratedServerOnly(t *testing.T) {
	if testing.Short() {
		t.Skip("generates and runs isolated race-enabled fixture")
	}
	_, file, _, _ := runtime.Caller(0)
	root, err := filepath.Abs(filepath.Join(filepath.Dir(file), "../.."))
	if err != nil {
		t.Fatal(err)
	}
	src := filepath.Join(filepath.Dir(file), "testdata/app")
	dst := t.TempDir()
	err = filepath.WalkDir(src, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, _ := filepath.Rel(src, path)
		target := filepath.Join(dst, rel)
		if d.IsDir() {
			return os.MkdirAll(target, 0700)
		}
		b, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		return os.WriteFile(target, b, 0600)
	})
	if err != nil {
		t.Fatal(err)
	}
	mod, err := os.OpenFile(filepath.Join(dst, "go.mod"), os.O_APPEND|os.O_WRONLY, 0600)
	if err != nil {
		t.Fatal(err)
	}
	fmt.Fprintf(mod, "\nreplace github.com/v-grabko1999/seagull-rpc => %s\n", filepath.ToSlash(root))
	mod.Close()
	sums, err := os.ReadFile(filepath.Join(root, "go.sum"))
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(filepath.Join(dst, "go.sum"), sums, 0600); err != nil {
		t.Fatal(err)
	}
	run := func(args ...string) string {
		t.Helper()
		cmd := exec.Command("go", args...)
		cmd.Dir = dst
		cmd.Env = append(os.Environ(), "GOFLAGS=-mod=mod", "GOWORK=off")
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("go %v: %v\n%s", args, err, out)
		}
		return string(out)
	}
	run("get", "github.com/v-grabko1999/seagull-rpc/rpcgen@v0.0.0")
	out := run("tool", "rpcgen", "-config", "seagull/rpcgen.json")
	if strings.Count(out, "WARNING [SG001]") != 2 {
		t.Fatalf("expected two SG001 warnings, got:\n%s", out)
	}
	for _, root := range []string{"Chat", "Audit"} {
		want := fmt.Sprintf("WARNING [SG001] Server-only dependency\nNode profile: chat\nRoot service: %s\nDependency: Room\nPath: %s → Room\nDeclaration: service/factory.go:12\nRoom embeds rpc.ServerOnly. Calls via RemoteRoom require reverse RPC.", root, root)
		if !strings.Contains(out, want) {
			t.Errorf("missing exact warning:\n%s\noutput:\n%s", want, out)
		}
	}
	for _, s := range []string{"WARNING [SG001]", "Node profile: chat", "Root service: Chat", "Root service: Audit", "Dependency: Room", "Path: Chat → Room", "Path: Audit → Room", "Declaration: service/factory.go:12", "Calls via RemoteRoom require reverse RPC."} {
		if !strings.Contains(out, s) {
			t.Errorf("missing warning %q in:\n%s", s, out)
		}
	}
	run("test", "-race", "./runtimecheck")
	writeFixture(t, dst, "service/nodes.go", "package service\n")
	if out = run("tool", "rpcgen", "-config", "seagull/rpcgen.json"); strings.Contains(out, "SG001") {
		t.Fatalf("monolith warning: %s", out)
	}
	deps := run("list", "-deps", "./generated/server")
	for _, path := range []string{"github.com/v-grabko1999/seagull-rpc/channel/seagull", "github.com/v-grabko1999/seagull-rpc/cluster/nodehost/seagull", "github.com/v-grabko1999/seagull-rpc/cluster/nodehost/managed", "github.com/v-grabko1999/seagull-rpc/dev", "go.opentelemetry.io"} {
		if strings.Contains(deps, path) {
			t.Errorf("generated monolith depends on %s", path)
		}
	}
}
