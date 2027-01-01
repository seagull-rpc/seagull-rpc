package clientgen

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	appTemplates "github.com/seagull-rpc/seagull-app-templates"
)

func TestPortableFrontendTemplates(t *testing.T) {
	fw, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	driver := filepath.Join(filepath.Dir(fw), "seagull-rpc-ts")
	if _, err := os.Stat(filepath.Join(driver, "frontend")); os.IsNotExist(err) {
		t.Skip("requires the sibling frontend SDK")
	}
	var catalog Catalog
	if err := catalog.AddTemplates(appTemplates.FS(), ""); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"pwa", "wails3"} {
		t.Run(id, func(t *testing.T) {
			m, err := catalog.Lookup(id)
			if err != nil {
				t.Fatal(err)
			}
			m.SDKVersion = "v1.2.3"
			files := make(map[string]string)
			if err := m.Render(t.TempDir(), "example.org/app", driver, m.Name, files); err != nil {
				t.Fatal(err)
			}
			recipe := filepath.Join("clients", "apps", m.Name, "seagull.mk")
			if !strings.Contains(files[recipe], "$(NPM_DEPS) $(SEAGULL_NPM_REMOTE)") {
				t.Fatal("npm install and ci must use the same workspace policy")
			}
			if strings.Contains(files[recipe], "--allow-remote=root") != (id == "pwa") {
				t.Fatal("only a browser release may opt into a direct SDK URL")
			}
			local := make(map[string]string)
			m.SDKVersion = ""
			if err := m.Render(t.TempDir(), "example.org/app", driver, m.Name, local); err != nil {
				t.Fatal(err)
			}
			if strings.Contains(local[recipe], "--allow-remote") {
				t.Fatal("local checkout enabled remote dependencies")
			}
			for path, body := range files {
				if strings.Contains(body, filepath.ToSlash(driver)) || strings.Contains(body, "seagull-rpc-ts/src/") {
					t.Fatalf("local checkout leaked into %s", path)
				}
				if strings.HasSuffix(path, ".json") && !json.Valid([]byte(body)) {
					t.Fatalf("invalid JSON in %s", path)
				}
				if id == "wails3" && strings.Contains(body, "@seagull/rpc") {
					t.Fatalf("browser SDK dependency in desktop file %s", path)
				}
			}
			if id == "pwa" {
				var pkg struct{ Dependencies map[string]string }
				if err := json.Unmarshal([]byte(files[filepath.Join("clients", "apps", "pwa", "package.json")]), &pkg); err != nil {
					t.Fatal(err)
				}
				if url := pkg.Dependencies["@seagull/rpc"]; url != "https://github.com/seagull-rpc/seagull-rpc-ts/releases/download/v1.2.3/seagull-rpc.tgz" {
					t.Fatalf("SDK dependency = %q", url)
				}
			}
		})
	}
}
