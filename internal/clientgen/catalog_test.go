package clientgen

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/fstest"
)

func put(t *testing.T, dir, path, body string) {
	t.Helper()
	file := filepath.Join(dir, path)
	if err := os.MkdirAll(filepath.Dir(file), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(file, []byte(body), 0600); err != nil {
		t.Fatal(err)
	}
}

func TestExternalToolkit(t *testing.T) {
	dir := t.TempDir()
	put(t, dir, "tools/client.json", `{"name":"inspector","language":"go","default":true,"frontend":{"templates":["shared","plugin"],"to":"web","options":{"Accent":"blue"}}}`)
	put(t, dir, "tools/client/main.go.tmpl", "package main\n// [[.Module]] [[.Generator]] [[.Name]]")
	put(t, dir, "tools/skill/SKILL.md.tmpl", "name: [[.Skill]]")
	put(t, dir, "driver/shared/style.css.tmpl", "body { color: [[.Accent]]; }")
	put(t, dir, "driver/plugin/app.ts.tmpl", "[[.Driver]] [[.Name]]")
	put(t, dir, "driver/plugin/temporary.ts", "outside")
	c, err := Discover(dir)
	if err != nil {
		t.Fatal(err)
	}
	selected, err := c.Select("")
	if err != nil || len(selected) != 1 || selected[0].ID != "tools" {
		t.Fatal(selected, err)
	}
	for _, bad := range []string{"tools,inspector", "inspector,", "tools,tools", "../other", "absent"} {
		if _, err = c.Select(bad); err == nil {
			t.Errorf("accepted %q", bad)
		}
	}
	m, err := c.Lookup("inspector")
	if err != nil {
		t.Fatal(err)
	}
	files := map[string]string{}
	root, driver := filepath.Join(dir, "app"), filepath.Join(dir, "driver")
	if err := m.Render(root, "example.org/test", driver, "desk_one", files); err != nil {
		t.Fatal(err)
	}
	for path, want := range map[string]string{
		"clients/apps/desk_one/main.go":                   "example.org/test tools desk_one",
		".agents/skills/seagull-client-desk-one/SKILL.md": "name: seagull-client-desk-one",
		"clients/apps/desk_one/web/style.css":             "color: blue",
		"clients/apps/desk_one/web/app.ts":                "../../../../driver desk_one",
	} {
		if !strings.Contains(files[filepath.FromSlash(path)], want) {
			t.Errorf("%s: %v", path, files)
		}
	}
	if len(files) != 4 {
		t.Fatal(files)
	}
	if err = m.Render(root, "example.org/test", driver, "desk_one", files); err == nil {
		t.Fatal("allowed two owners")
	}
	if err = m.Render(root, "example.org/test", driver, "../desk", map[string]string{}); err == nil {
		t.Fatal("accepted traversal")
	}
}

func TestInvalidToolkit(t *testing.T) {
	for _, config := range []string{
		`{}`, `{"name":"x","language":"go","unknown":true}`,
		`{"name":"../admin","language":"go"}`, `{"name":"x","language":"go"} {}`,
		`{"name":"x","language":"go","frontend":{"templates":["../out"],"to":"web"}}`,
		`{"name":"x","language":"go","frontend":{"templates":["ui"],"to":"../other"}}`,
		`{"name":"x","language":"go","frontend":{"templates":["ui"],"to":"C:\\out"}}`,
		`{"name":"x","language":"go","frontend":{"templates":["ui"],"to":".","workspace":"../shared"}}`,
		`{"name":"x","language":"go","frontend":{"templates":["ui"],"to":".","workspace":"."}}`,
		`{"name":"x","language":"go","requires":{"../dep":"v1.0.0"}}`,
	} {
		dir := t.TempDir()
		put(t, dir, "test/client.json", config)
		if _, err := Discover(dir); err == nil {
			t.Errorf("allowed %s", config)
		}
	}
	dir, extra := t.TempDir(), t.TempDir()
	put(t, dir, "local/client.json", `{"name":"alias","language":"go"}`)
	put(t, extra, "alias/client.json", `{"name":"other","language":"go"}`)
	if _, err := Discover(dir, extra); err == nil {
		t.Fatal("alias collision")
	}
}

func TestApplicationAndCommand(t *testing.T) {
	dir := t.TempDir()
	put(t, dir, "command/main.go.tmpl", `package main
import app "[[.Module]]/clients/apps/[[.Name]]"
func main() { app.Run() }`)
	put(t, dir, "client/application.go.tmpl", "package desktop")
	m := Module{ID: "desktop", Dir: dir}
	files := map[string]string{}
	if err := m.Render(dir, "example.org/test", "", "desk", files); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(files[filepath.Join("cmd", "desk", "main.go")], "example.org/test/clients/apps/desk") ||
		files[filepath.Join("clients", "apps", "desk", "application.go")] != "package desktop" || len(files) != 2 {
		t.Fatal(files)
	}
	for _, name := range []string{"server", "nodes", "rpcgen"} {
		if err := m.Render(dir, "example.org/test", "", name, map[string]string{}); err == nil || !strings.Contains(err.Error(), "cmd/"+name) {
			t.Errorf("cmd/%s: %v", name, err)
		}
	}
}

func TestSharedWorkspace(t *testing.T) {
	project, templates := t.TempDir(), t.TempDir()
	put(t, templates, "package.json.tmpl", `{"private":true}`)
	put(t, templates, "shared/src/theme.ts.tmpl", "export const app = '[[.Module]]'")
	put(t, templates, "shared/assets/icon.svg.tmpl", "<svg/>")
	put(t, templates, "shared/data/app.json.tmpl", "{}")
	put(t, project, "clients/shared/assets/icon.svg", "<svg>custom</svg>")
	files := map[string]string{}
	for range 2 {
		if err := (Module{}).renderWorkspace(project, filepath.Dir(templates), filepath.Base(templates), "demo", files); err != nil {
			t.Fatal(err)
		}
	}
	if len(files) != 3 || files[filepath.Join("clients", "package.json")] != `{"private":true}` ||
		files[filepath.Join("clients", "shared", "src", "theme.ts")] != "export const app = 'demo'" ||
		files[filepath.Join("clients", "shared", "data", "app.json")] != "{}" {
		t.Fatal(files)
	}
	put(t, templates, "shared/data/app.json.tmpl", `{"other":true}`)
	if err := (Module{}).renderWorkspace(project, filepath.Dir(templates), filepath.Base(templates), "demo", files); err == nil || !strings.Contains(err.Error(), "app.json") {
		t.Errorf("two versions of the same resource: %v", err)
	}
	put(t, templates, "apps/rogue/main.ts.tmpl", "export {}")
	if err := (Module{}).renderWorkspace(project, filepath.Dir(templates), filepath.Base(templates), "demo", map[string]string{}); err == nil || !strings.Contains(err.Error(), "main.ts") {
		t.Errorf("client file in a shared template: %v", err)
	}
}

func TestRejectUnsafeOrIncompleteTemplate(t *testing.T) {
	dir := t.TempDir()
	put(t, dir, "client/info.txt.tmpl", "[[.Missing]]")
	m := Module{ID: "preview", Dir: dir}
	if err := m.Render(dir, "m", "", "test", map[string]string{}); err == nil {
		t.Fatal("unknown variable")
	}
	put(t, dir, "client/info.txt.tmpl", "[[.Name]]")
	if err := os.Symlink(filepath.Join(dir, "client/info.txt.tmpl"), filepath.Join(dir, "client/link.tmpl")); err != nil {
		t.Skip(err)
	}
	if err := m.Render(dir, "m", "", "test", map[string]string{}); err == nil {
		t.Fatal("linked source")
	}
}

func TestSharedLogoPathForFrontendDestinations(t *testing.T) {
	project, driver := t.TempDir(), t.TempDir()
	put(t, driver, "workspace/shared/assets/logo.svg.tmpl", "<svg/>")
	put(t, driver, "vue/index.html.tmpl", `<link rel="icon" href="[[.SharedLogo]]">`)
	for _, tc := range []struct{ name, dest, want string }{
		{"pwa", ".", "../../shared/assets/logo.svg"},
		{"wails", "frontend", "../../../shared/assets/logo.svg"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := Module{ID: tc.name, Frontend: &Frontend{Workspace: "workspace", Templates: []string{"vue"}, To: tc.dest}}
			files := map[string]string{}
			if err := m.Render(project, "example.org/test", driver, tc.name, files); err != nil {
				t.Fatal(err)
			}
			index := filepath.Join("clients", "apps", tc.name, tc.dest, "index.html")
			if got := files[index]; got != `<link rel="icon" href="`+tc.want+`">` {
				t.Fatalf("index = %q", got)
			}
			resolved := filepath.Clean(filepath.Join(filepath.Dir(index), filepath.FromSlash(tc.want)))
			if files[resolved] != "<svg/>" {
				t.Fatalf("missing generated logo %q", resolved)
			}
		})
	}
}

func TestEmbeddedFrontendCompatibility(t *testing.T) {
	catalog := Catalog{}
	err := catalog.AddTemplates(fstest.MapFS{
		"pwa/client.json":                {Data: []byte(`{"name":"pwa","language":"typescript"}`)},
		"pwa/frontend/pwa/src/page.tmpl": {Data: []byte("embedded [[.Name]]")},
	}, "")
	if err != nil {
		t.Fatal(err)
	}
	toolkit := t.TempDir()
	put(t, toolkit, "custom/client.json", `{"name":"custom","language":"go","frontend":{"templates":["frontend/pwa/src"],"to":"frontend"}}`)
	if err := catalog.AddDirectory(toolkit); err != nil {
		t.Fatal(err)
	}
	custom, err := catalog.Lookup("custom")
	if err != nil {
		t.Fatal(err)
	}
	project, driver := t.TempDir(), t.TempDir()
	custom.SDKVersion = "test"
	path := filepath.Join("clients", "apps", "custom", "frontend", "page")
	render := func() (string, error) {
		files := map[string]string{}
		err := custom.Render(project, "example.org/app", driver, "custom", files)
		return files[path], err
	}
	if _, err := render(); err == nil {
		t.Fatal("empty SDK directory accepted")
	}
	put(t, driver, "go.mod", "module github.com/seagull-rpc/seagull-rpc-ts")
	put(t, driver, "driver/driver.go", "package driver")
	put(t, driver, "frontend/vue/client.tmpl", "shared SDK contents")
	if got, err := render(); err != nil || got != "embedded custom" {
		t.Fatalf("SDK without moved subtree: %q, %v", got, err)
	}
	t.Run("symlink to SDK root", func(t *testing.T) {
		link := filepath.Join(t.TempDir(), "sdk")
		if err := os.Symlink(driver, link); err != nil {
			t.Fatal(err)
		}
		files := map[string]string{}
		if err := custom.Render(project, "example.org/app", link, "custom", files); err != nil {
			t.Fatal(err)
		}
		if got := files[path]; got != "embedded custom" {
			t.Fatalf("embedded file = %q", got)
		}
	})
	t.Run("symlink inside SDK", func(t *testing.T) {
		sdk := t.TempDir()
		put(t, sdk, "go.mod", "module github.com/seagull-rpc/seagull-rpc-ts")
		put(t, sdk, "driver/driver.go", "package driver")
		frontend := filepath.Join(sdk, "frontend")
		if err := os.Symlink(filepath.Join(driver, "frontend"), frontend); err != nil {
			t.Fatal(err)
		}
		err := custom.Render(project, "example.org/app", sdk, "custom", map[string]string{})
		if err == nil || !strings.Contains(err.Error(), frontend) {
			t.Fatalf("symlinked SDK frontend: %v", err)
		}
	})
	put(t, driver, "frontend/pwa/partial.tmpl", "partial SDK contents")
	if _, err := render(); err == nil {
		t.Fatal("existing SDK subtree with missing src directory was masked")
	}
	put(t, driver, "frontend/pwa/src/README.md", "no template")
	if _, err := render(); err == nil || !strings.Contains(err.Error(), ".tmpl") {
		t.Fatalf("existing empty template source: %v", err)
	}
	put(t, driver, "frontend/pwa/src/page.tmpl", "external [[.Name]]")
	if got, err := render(); err != nil || got != "external custom" {
		t.Fatalf("explicit SDK: %q, %v", got, err)
	}
	put(t, driver, "frontend/pwa/src/page.tmpl", "[[.Missing]]")
	if _, err := render(); err == nil || !strings.Contains(err.Error(), "Missing") {
		t.Fatalf("broken source was not reported: %v", err)
	}

	linkDriver := t.TempDir()
	put(t, linkDriver, "frontend/vue/client.tmpl", "shared SDK contents")
	if err := os.Symlink(filepath.Join(driver, "frontend/pwa"), filepath.Join(linkDriver, "frontend/pwa")); err != nil {
		t.Fatal(err)
	}
	if err := custom.Render(project, "example.org/app", linkDriver, "custom", map[string]string{}); err == nil {
		t.Fatal("symlinked stock subtree accepted")
	}

	invalid := t.TempDir()
	put(t, invalid, "invalid/client.json", `{"name":"invalid","language":"go","ExplicitDriver":true}`)
	if err := catalog.AddDirectory(invalid); err == nil || !strings.Contains(err.Error(), "unknown field") {
		t.Fatalf("internal option accepted in an external manifest: %v", err)
	}

	collision := t.TempDir()
	put(t, collision, "pwa/client.json", `{"name":"pwa","language":"go"}`)
	if err := catalog.AddDirectory(collision); err == nil || !strings.Contains(err.Error(), "embedded:pwa") {
		t.Fatalf("duplicate standard template: %v", err)
	}
}
