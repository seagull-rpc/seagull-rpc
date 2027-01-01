package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/seagull-rpc/seagull-rpc/internal/genconfig"
)

func writeKit(t *testing.T, root string, files map[string]string) {
	t.Helper()
	for p, v := range files {
		path := filepath.Join(root, p)
		if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(v), 0600); err != nil {
			t.Fatal(err)
		}
	}
}

func TestToolkitSelection(t *testing.T) {
	framework, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	kit, err := toolkit(framework, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, row := range []struct {
		list  string
		names string
		api   bool
	}{
		{"", "pwa,wails", false}, {"pwa,wails", "pwa,wails", false}, {"wails3", "wails", false}, {"pwa", "pwa", false}, {"pwa,wails3", "pwa,wails", true}, {"native", "native", false},
	} {
		modules, err := kit.Select(row.list)
		if err != nil {
			t.Fatal(err)
		}
		var names []string
		for _, m := range modules {
			names = append(names, m.Name)
		}
		if got := strings.Join(names, ","); got != row.names {
			t.Errorf("got %s", got)
		}
		if row.api || row.list == "native" {
			driver := t.TempDir()
			writeKit(t, driver, map[string]string{"driver/driver.go": "package driver"})
			p := newSetup(moduleSource{dir: driver})
			for _, m := range modules {
				if err = p.plan(t.TempDir(), "example.org/test", m.Name, m, row.api); err != nil {
					t.Fatal(err)
				}
			}
			for file := range p.files {
				if file != "cmd/rpcgen/browser.go" {
					t.Errorf("%s: unwanted %s", row.list, file)
				}
			}
			if p.requires["github.com/wailsapp/wails/v3"] != "" {
				t.Error("unwanted dependency")
			}
		}
	}
	for _, args := range [][]string{
		{"client", "probe", "--generator", "native", "--lang", "go"},
		{"client", "probe", "--generator", "native", "--remove"},
		{"client", "probe", "--lang", "go", "--driver", "example"},
		{"new", "a", "--clients", "pwa", "--go-only"},
	} {
		if err := run(args); err == nil {
			t.Error("accepted", args)
		}
	}
}

func TestAgentGuidesAreUserOwned(t *testing.T) {
	root := t.TempDir()
	writeKit(t, root, map[string]string{"AGENTS.md": "local", "go.mod": "module demo\n"})
	if err := addAgentGuides(root, "demo"); err != nil {
		t.Fatal(err)
	}
	if read(t, root, "AGENTS.md") != "local" {
		t.Fatal("edited guide")
	}
	dir := ".agents/skills"
	for _, skill := range []string{"seagull-trace", "seagull-composition", "seagull-contract"} {
		name := filepath.Join(dir, skill, "SKILL.md")
		if !strings.HasPrefix(read(t, root, name), "---\nname: "+skill+"\ndescription: ") {
			t.Fatal(name)
		}
		writeKit(t, root, map[string]string{name: "handwritten"})
		if err := addAgentGuides(root, "demo"); err != nil || read(t, root, name) != "handwritten" {
			t.Fatal(err)
		}
	}
	if _, err := os.Stat(filepath.Join(root, "cmd")); !os.IsNotExist(err) {
		t.Fatal(err)
	}
	other, outside := t.TempDir(), t.TempDir()
	if err := os.Symlink(outside, filepath.Join(other, ".agents")); err != nil {
		t.Skip(err)
	}
	if err := addAgentGuides(other, "demo"); err == nil {
		t.Fatal("output redirected by symlink")
	}
	if files, _ := os.ReadDir(outside); len(files) != 0 {
		t.Fatal(files)
	}
}

func TestInstallExternalClient(t *testing.T) {
	if testing.Short() {
		t.Skip("runs CLI and builds consumer")
	}
	fw, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	tmp := t.TempDir()
	app, kit := filepath.Join(tmp, "project space"), filepath.Join(tmp, "templates")
	writeKit(t, kit, map[string]string{
		"terminal/client.json": `{"name":"viewer","language":"go","description":"Console"}`,
		"terminal/command/main.go.tmpl": `package main
import (
 "context"
 "crypto/ed25519"
 "crypto/rand"
 "fmt"
 "net/http/httptest"
 "strings"
 "time"
 "github.com/seagull-rpc/seagull-rpc/client"
	"github.com/seagull-rpc/seagull-rpc/channel/seagull/rotation"
 channel "github.com/seagull-rpc/seagull-rpc/channel/seagull"
 "[[.Module]]/internal/server"
 api "[[.Module]]/internal/generated/clients/[[.Name]]"
)
func must(err error){if err!=nil{panic(err)}}
func main(){
 ctx,cancel:=context.WithTimeout(context.Background(),10*time.Second)
 defer cancel()
 pub,key,err:=ed25519.GenerateKey(rand.Reader);must(err)
 h,stop,err:=server.New(ctx,rotation.Signer{Key:key},nil);must(err);defer stop()
 srv:=httptest.NewServer(h);defer srv.Close()
 link:=channel.NewClient(channel.ClientConfig{URL:"ws"+strings.TrimPrefix(srv.URL,"http")+"/rpc",Upgrade:"ws",KeyID:"local",SignPub:pub})
 c,err:=client.New(link);must(err);defer c.Close()
 must(c.Start(ctx,client.Config{}))
 fmt.Printf("[[.Name]] %T %s",api.New(c),c.Session().Stats().Transport)
}
`,
		"terminal/client/AGENTS.md.tmpl": "guide [[.Name]]",
		"terminal/skill/SKILL.md.tmpl":   "---\nname: [[.Skill]]\ndescription: Sample\n---\n",
		"broken/client.json":             `{"name":"broken","language":"missing"}`,
		"broken/client/some.txt.tmpl":    "example",
	})
	writeKit(t, app, map[string]string{".git/keep": "preserve"})
	createArgs := []string{"new", app, "--module", "example.org/consumer", "--framework", fw, "--gen-clients", kit, "--clients"}
	if err := run(append(createArgs, "broken")); err == nil {
		t.Fatal("unknown driver worked")
	}
	if _, err := os.Stat(filepath.Join(app, "go.mod")); !os.IsNotExist(err) {
		t.Fatal("partial project", err)
	}
	if err := run(append(createArgs, "terminal")); err != nil {
		t.Fatal(err)
	}
	if read(t, app, ".git/keep") != "preserve" {
		t.Fatal("changed existing checkout")
	}
	t.Chdir(app)
	for _, name := range []string{"AGENTS.md", "clients/apps/viewer/AGENTS.md", ".agents/skills/seagull-client-viewer/SKILL.md"} {
		if read(t, app, name) == "" {
			t.Fatal(name)
		}
		writeKit(t, app, map[string]string{name: "owned"})
	}
	if err := run([]string{"agents"}); err != nil {
		t.Fatal(err)
	}
	if err := run([]string{"generate"}); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"AGENTS.md", "clients/apps/viewer/AGENTS.md", ".agents/skills/seagull-client-viewer/SKILL.md"} {
		if read(t, app, name) != "owned" {
			t.Fatal("overwritten", name)
		}
	}
	install := func(name, id string) error {
		return run([]string{"client", name, "--generator", id, "--gen-clients", kit})
	}
	before := read(t, app, "seagull/clients.json")
	if err := install("oops", "broken"); err == nil {
		t.Fatal("bad driver accepted")
	}
	if read(t, app, "seagull/clients.json") != before {
		t.Fatal("changed rules")
	}
	if _, err := os.Stat("clients/apps/oops"); !os.IsNotExist(err) {
		t.Fatal("partial files", err)
	}
	writeKit(t, app, map[string]string{"cmd/bot/main.go": "package main\nfunc main(){}\n"})
	if err := install("bot", "terminal"); err == nil || read(t, app, "cmd/bot/main.go") != "package main\nfunc main(){}\n" {
		t.Fatal("overwrote manual client")
	}
	if err := install("second", "terminal"); err != nil {
		t.Fatal(err)
	}
	cfg, err := genconfig.Load("seagull/clients.json")
	if err != nil || cfg.Clients["viewer"] != "go" || cfg.Clients["second"] != "go" {
		t.Fatal(cfg, err)
	}
	for _, name := range []string{"viewer", "second"} {
		out, err := goOutput(app, "run", "./cmd/"+name)
		if err != nil || string(out) != name+" *client.Client ws" {
			t.Fatal(string(out), err)
		}
	}
}

func TestToolkitWithPreviousFrameworkCatalog(t *testing.T) {
	framework := t.TempDir()
	writeKit(t, framework, map[string]string{
		"gen-clients/native/client.json": `{"name":"native","language":"go"}`,
		"gen-clients/pwa/client.json":    `{"name":"pwa","language":"typescript","description":"previous PWA"}`,
		"gen-clients/wails3/client.json": `{"name":"wails","language":"go","description":"previous Wails"}`,
	})
	kit, err := toolkit(framework, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(kit.Modules) != 3 {
		t.Fatalf("unexpected number of standard generators: %d", len(kit.Modules))
	}
	pwa, err := kit.Lookup("pwa")
	if err != nil || pwa.Description != "previous PWA" {
		t.Fatalf("previous PWA manifest was not preserved: %+v, %v", pwa, err)
	}
	external := t.TempDir()
	writeKit(t, external, map[string]string{"pwa/client.json": `{"name":"pwa","language":"typescript"}`})
	if _, err := toolkit(framework, map[string]string{"gen-clients": external}); err == nil {
		t.Fatal("external duplicate was accepted")
	}
	writeKit(t, framework, map[string]string{"gen-clients/pwa/client.json": "{broken"})
	if _, err := toolkit(framework, nil); err == nil {
		t.Fatal("malformed previous PWA manifest was masked")
	}
}
