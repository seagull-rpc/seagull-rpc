// Package architecture_test protects the dependency boundary of the SDK.
package architecture_test

import (
	"io/fs"
	"os"
	"os/exec"
	"strings"
	"testing"
)

func TestNoDatabaseDependencies(t *testing.T) {
	packages := []string{
		"./cmd/seagull", "./cmd/rpcgen", "./rpcgen", "./client", "./server", "./rpc",
		"./channel/...", "./compression/...", "./serialization/...", "./cluster/...",
		"./dev", "./virtual", "./wails", "./config", "./appdata", "./auth/...",
	}
	args := append([]string{"list", "-deps", "-f", "{{.ImportPath}} {{join .Imports \" \"}}"}, packages...)
	cmd := exec.CommandContext(t.Context(), "go", args...)
	cmd.Dir = "../.."
	data, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("list dependencies: %v\n%s", err, data)
	}
	for line := range strings.Lines(string(data)) {
		fields := strings.Fields(line)
		if len(fields) == 0 {
			continue
		}
		path := fields[0]
		// google/uuid exposes database/sql/driver interfaces. Keep the actual
		// database/sql package out of the binary and every SQL import out of our code.
		if path == "database/sql" {
			t.Errorf("RPC/CLI loads %s", path)
		}
		if strings.HasPrefix(path, "github.com/v-grabko1999/seagull-rpc/") {
			for _, dep := range fields[1:] {
				if dep == "database/sql" || strings.HasPrefix(dep, "database/sql/") {
					t.Errorf("%s imports %s", path, dep)
				}
			}
		}
		for _, bad := range []string{
			"modernc.org/sqlite", "github.com/mattn/go-sqlite3", "github.com/golang-migrate/migrate",
			"github.com/sqlc-dev/sqlc", "github.com/coocood/freecache", "github.com/dgraph-io/badger",
			"github.com/v-grabko1999/cache", "github.com/v-grabko1999/seagull-rpc/storage",
			"github.com/v-grabko1999/seagull_example", "github.com/wailsapp/wails",
		} {
			if path == bad || strings.HasPrefix(path, bad+"/") {
				t.Errorf("RPC/CLI loads %s", path)
			}
		}
	}
}

func TestCoreIsIndependentOfRuntimeDrivers(t *testing.T) {
	for _, target := range []string{"./client", "./server", "./rpc", "./channel", "./cluster", "./cluster/nodehost", "./telemetry", "./compression", "./serialization"} {
		t.Run(strings.TrimPrefix(target, "./"), func(t *testing.T) {
			cmd := exec.CommandContext(t.Context(), "go", "list", "-deps", "-f", "{{.ImportPath}}", target)
			cmd.Dir = "../.."
			data, err := cmd.CombinedOutput()
			if err != nil {
				t.Fatalf("list dependencies: %v\n%s", err, data)
			}
			for line := range strings.Lines(string(data)) {
				path := strings.TrimSpace(line)
				for _, bad := range []string{
					"github.com/v-grabko1999/seagull-rpc/channel/seagull", "github.com/v-grabko1999/seagull-rpc/internal/seagull", "github.com/gorilla/websocket", "github.com/pion",
					"github.com/quic-go", "github.com/cloudflare/circl", "go.opentelemetry.io",
					"github.com/klauspost/compress", "github.com/vmihailenco",
					"github.com/v-grabko1999/seagull-rpc/serialization/messagepack", "github.com/v-grabko1999/seagull-rpc/serialization/jsoncodec", "github.com/v-grabko1999/seagull-rpc/dev",
					"github.com/v-grabko1999/seagull-rpc/cluster/nodehost/seagull", "github.com/v-grabko1999/seagull-rpc/cluster/nodehost/managed",
				} {
					if path == bad || strings.HasPrefix(path, bad+"/") {
						t.Errorf("%s depends on driver or SDK %s", target, path)
					}
				}
			}
		})
	}
}

func TestScaffoldAndGeneratorBoundaries(t *testing.T) {
	root := os.DirFS("../..")
	for _, dir := range []string{"cmd/seagull", "gen-clients", "rpcgen", "internal/clientgen", "internal/genconfig", "cluster/nodehost"} {
		err := fs.WalkDir(root, dir, func(path string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if d.IsDir() {
				if d.Name() == "testdata" {
					return fs.SkipDir
				}
				return nil
			}
			if strings.HasSuffix(path, "_test.go") || (!strings.HasSuffix(path, ".go") && !strings.HasSuffix(path, ".tmpl")) {
				return nil
			}
			b, err := fs.ReadFile(root, path)
			if err != nil {
				return err
			}
			for _, bad := range []string{"sqlc", "sqlite", "seagull.db", "database/sql", "internal/storage", "lib/storage", "OpenNode", "dbPath", "internal/client/", "internal/service/clients.json", "internal/service/rpcgen.json"} {
				if strings.Contains(strings.ToLower(path+"\n"+string(b)), strings.ToLower(bad)) {
					t.Errorf("%s: project-specific assumption %q", path, bad)
				}
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
}
