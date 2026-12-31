package main

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

// This exercises the installed CLI, including a compiled application client,
// outside go.work and with Go as the only command on PATH.
func TestCLIEmbeddedSettings(t *testing.T) {
	if testing.Short() || runtime.GOOS == "windows" {
		t.Skip("requires POSIX process signals")
	}
	dir := t.TempDir()
	framework, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	goBin, err := exec.LookPath("go")
	if err != nil {
		t.Fatal(err)
	}
	if err = os.Symlink(goBin, filepath.Join(dir, "go")); err != nil {
		t.Fatal(err)
	}
	t.Setenv("GOWORK", "off")
	t.Setenv("XDG_CONFIG_HOME", filepath.Join(dir, "config"))
	t.Setenv("GOFLAGS", "-buildvcs=false")
	t.Setenv("CGO_ENABLED", "0")
	t.Setenv("PATH", dir)
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Minute)
	defer cancel()
	run := func(t *testing.T, cwd, bin string, args ...string) string {
		t.Helper()
		cmd := exec.CommandContext(ctx, bin, args...)
		cmd.Dir = cwd
		var stdout, stderr bytes.Buffer
		cmd.Stdout = &stdout
		cmd.Stderr = &stderr
		if err := cmd.Run(); err != nil {
			t.Fatalf("%s %v: %v\n%s\n%s", bin, args, err, stdout.String(), stderr.String())
		}
		return stdout.String()
	}
	cli := filepath.Join(dir, "seagull")
	run(t, framework, goBin, "build", "-o", cli, "./cmd/seagull")
	root := filepath.Join(dir, "app")
	// Exercise publishing into an existing Git checkout. Its private key
	// must retain the same permissions as a newly created project.
	if err := os.MkdirAll(filepath.Join(root, ".git"), 0755); err != nil {
		t.Fatal(err)
	}
	run(t, dir, cli, "new", root, "--module", "example.org/project", "--framework", framework, "--go-only")
	seed, pin := checkServerKey(t, root)
	for _, args := range [][]string{
		{"module", "label"},
		{"service", "Notes", "--clients", "native"},
		{"contract", "Notes", "Echo", "--public"},
	} {
		run(t, root, cli, args...)
	}
	write := func(name, data string) {
		t.Helper()
		path := filepath.Join(root, name)
		if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
	}
	sources := map[string]string{
		"label.go":      "internal/modules/label/label.go",
		"factory.go":    "internal/service/service.go",
		"notes.go":      "internal/service/notes.go",
		"notes_echo.go": "internal/service/notes_echo.go",
		"probe.go":      "cmd/native/main.go",
	}
	for from, to := range sources {
		write(to, read(t, "testdata/embedded", from))
	}
	write("seagull/config/app.json", `{"prefix":"inside-"}`)
	write("seagull/config/limits.ini", "[output]\ncopies=3\n")
	write("internal/service/nodes.go", "package service\nimport \"github.com/v-grabko1999/seagull-rpc/rpc\"\nvar _ = rpc.NewNode[Shared](\"notes\")\n")
	run(t, root, cli, "build")
	run(t, root, cli, "generate")
	run(t, root, cli, "check")
	if _, err := os.Stat(filepath.Join(root, "internal/server/.seagull")); !os.IsNotExist(err) {
		t.Fatal("the generated test left a node authority in a source package", err)
	}
	if next, pub := checkServerKey(t, root); next != seed || pub != pin {
		t.Fatal("ordinary build, generation or checks rotated the key")
	}
	for from, to := range sources {
		if read(t, root, to) != read(t, "testdata/embedded", from) {
			t.Fatal("overwrote handwritten", to)
		}
	}
	deps := run(t, root, goBin, "list", "-deps", "./...")
	for _, bad := range []string{"database/sql\n", "sqlite", "sqlc", "/migrate", "/storages/", "wailsapp"} {
		if strings.Contains(deps, bad) {
			t.Fatalf("Go-only dependency %s", bad)
		}
	}
	probe := filepath.Join(dir, "probe")
	run(t, root, goBin, "build", "-o", probe, "./cmd/native")
	if err := os.Rename(filepath.Join(root, "seagull/config"), filepath.Join(dir, "offline")); err != nil {
		t.Fatal(err)
	}

	// No source configuration is available to the deployed executables.
	work := t.TempDir()
	bin := filepath.Join(root, "bin")
	server := filepath.Join(bin, "seagull-server")
	node := filepath.Join(bin, "seagull-node-notes")
	help, err := exec.Command(server, "-help").CombinedOutput()
	if err != nil {
		t.Fatalf("server help: %v: %s", err, help)
	}
	for _, flag := range []string{"-dev", "-dev-port", "-dev-sample", "-telemetry", "-otlp-endpoint"} {
		if !strings.Contains(string(help), flag) {
			t.Fatalf("server help is missing %s: %s", flag, help)
		}
	}
	reject := func(t *testing.T, cwd, exe, want string, args ...string) {
		t.Helper()
		ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, exe, args...)
		cmd.Dir = cwd
		data, err := cmd.CombinedOutput()
		if err == nil || !bytes.Contains(data, []byte(want)) || bytes.Contains(data, []byte("ws://")) {
			t.Fatalf("expected %q from %s, got %v: %s", want, exe, err, data)
		}
	}
	for _, exe := range []string{server, node, probe} {
		data, err := os.ReadFile(exe)
		if err != nil {
			t.Fatal(err)
		}
		if bytes.Contains(data, []byte(seed)) {
			t.Fatal("private key found in executable", exe)
		}
	}
	// Binding must win over loading credentials or starting the node authority.
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	privateKey := filepath.Join(root, ".seagull/rpc.key")
	if err := os.Rename(privateKey, privateKey+".away"); err != nil {
		t.Fatal(err)
	}
	reject(t, bin, server, "already in use", "-addr", listener.Addr().String())
	reject(t, bin, server, "rpc.key", "-addr", "127.0.0.1:0")
	if _, err := os.Lstat(privateKey); !os.IsNotExist(err) {
		t.Fatal("startup provisioned a missing signing key", err)
	}
	if err := os.Rename(privateKey+".away", privateKey); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(root, ".seagull/server.key")); !os.IsNotExist(err) {
		t.Fatal("busy listener initialized node authority", err)
	}
	startServer := func(t *testing.T, cwd string) (int, string) {
		t.Helper()
		id, log := startProgram(t, cwd, server, "/rpc", "-addr", "127.0.0.1:0")
		_, rest, _ := strings.Cut(log, "ws://")
		addr, _, ok := strings.Cut(rest, "/rpc")
		if !ok || strings.HasSuffix(addr, ":0") {
			t.Fatal("expected actual bound address", log)
		}
		return id, addr
	}
	check := func(t *testing.T, addr, probe, source string, pid int) {
		t.Helper()
		if got, want := run(t, work, probe, addr), fmt.Sprintf("%d|%s-inside-okokok", pid, source); got != want {
			t.Fatalf("RPC returned %q, want %q", got, want)
		}
	}
	// The deployed client and server must work without any public key file.
	pinPath := filepath.Join(root, publicKeyPath)
	if err := os.Rename(pinPath, pinPath+".away"); err != nil {
		t.Fatal(err)
	}
	t.Run("bin and node", func(t *testing.T) {
		id, addr := startServer(t, bin)
		check(t, addr, probe, "server", id)
		run(t, work, server, "issue-node", "-profile", "notes", "-id", "first", "-out", "first.node.json")
		id, _ = startProgram(t, work, node, "Node ready", "-server", "http://"+addr, "-config", "first.node.json", "-transport", "ws")
		check(t, addr, probe, "notes", id)
	})
	for _, dir := range []string{bin, work} {
		if _, err := os.Stat(filepath.Join(dir, ".seagull")); !os.IsNotExist(err) {
			t.Fatal("unexpected working-directory state", dir, err)
		}
	}
	t.Run("restart outside project", func(t *testing.T) {
		id, addr := startServer(t, work)
		check(t, addr, probe, "server", id)
	})
	if err := os.Rename(pinPath+".away", pinPath); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(root, ".seagull/server.key")); !os.IsNotExist(err) {
		t.Fatal("generated server created a separate signing key for nodes", err)
	}
	credential := read(t, work, "first.node.json")
	record := read(t, root, ".seagull/node-first.json")
	// The same unmodified executables must catch up after offline rotations,
	// and use the last verified key on the next process start.
	for _, n := range []int{3, 1} {
		for range n {
			run(t, bin, goBin, "tool", "seagull", "key", "rotate")
		}
		if next, pub := checkServerKey(t, root); next == seed || pub == pin {
			t.Fatal("rotation did not replace both keys")
		} else {
			seed, pin = next, pub
		}
		t.Run("planned rotation", func(t *testing.T) {
			id, addr := startServer(t, work)
			check(t, addr, probe, "server", id)
			id, _ = startProgram(t, work, node, "Node ready", "-server", "http://"+addr, "-config", "first.node.json", "-transport", "ws")
			check(t, addr, probe, "notes", id)
		})
	}
	oldNode := filepath.Join(dir, "old-node")
	if err := os.Rename(node, oldNode); err != nil {
		t.Fatal(err)
	}
	run(t, bin, goBin, "tool", "seagull", "key", "reset")
	if next, pub := checkServerKey(t, root); next == seed || pub == pin {
		t.Fatal("reset did not replace both keys")
	}
	if read(t, work, "first.node.json") != credential || read(t, root, ".seagull/node-first.json") != record {
		t.Fatal("rotating the server identity changed a node credential")
	}
	reject(t, work, server, "does not match", "-addr", "127.0.0.1:0")
	if err := os.Rename(filepath.Join(dir, "offline"), filepath.Join(root, "seagull/config")); err != nil {
		t.Fatal(err)
	}
	run(t, root, cli, "build")
	fresh := filepath.Join(dir, "fresh")
	run(t, root, goBin, "build", "-o", fresh, "./cmd/native")
	t.Run("emergency reset", func(t *testing.T) {
		id, addr := startServer(t, work)
		reject(t, work, probe, "rejected server key", addr)
		reject(t, work, oldNode, "verify the RPC server key", "-server", "http://"+addr, "-config", "first.node.json", "-transport", "ws")
		check(t, addr, fresh, "server", id)
		id, _ = startProgram(t, work, node, "Node ready", "-server", "http://"+addr, "-config", "first.node.json", "-transport", "ws")
		check(t, addr, fresh, "notes", id)
	})
}

func startProgram(t *testing.T, dir, bin, ready string, args ...string) (int, string) {
	t.Helper()
	log, err := os.CreateTemp(dir, "run-*.log")
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(bin, args...)
	cmd.Dir = dir
	cmd.Stdout = log
	cmd.Stderr = log
	if err = cmd.Start(); err != nil {
		log.Close()
		t.Fatal(err)
	}
	log.Close()
	exited := make(chan struct{})
	var waitErr error
	go func() { waitErr = cmd.Wait(); close(exited) }()
	t.Cleanup(func() {
		_ = cmd.Process.Signal(os.Interrupt)
		select {
		case <-exited:
		case <-time.After(10 * time.Second):
			_ = cmd.Process.Kill()
			<-exited
			t.Error("shutdown timed out:", bin)
		}
		if waitErr != nil {
			t.Error("process failed:", bin, waitErr)
		}
	})
	limit := time.After(20 * time.Second)
	for {
		data, err := os.ReadFile(log.Name())
		if err != nil {
			t.Fatal(err)
		}
		if bytes.Contains(data, []byte(ready)) && bytes.HasSuffix(data, []byte("\n")) {
			return cmd.Process.Pid, string(data)
		}
		select {
		case <-limit:
			t.Fatalf("%s not ready: %s", bin, data)
		case <-exited:
			t.Fatalf("%s exited: %s", bin, data)
		case <-time.After(20 * time.Millisecond):
		}
	}
}
