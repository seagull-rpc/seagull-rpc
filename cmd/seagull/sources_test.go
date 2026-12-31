package main

import (
	"archive/zip"
	"encoding/json"
	"os"
	"path/filepath"
	"runtime/debug"
	"slices"
	"strings"
	"testing"

	"github.com/v-grabko1999/seagull-rpc/internal/clientgen"
)

const (
	testRelease  = "v1.2.3"
	testRevision = "v0.0.0-20261230234000-123456789abc"
)

func TestInstalledVersion(t *testing.T) {
	for _, tc := range []struct {
		version, want string
		localGit      bool
	}{
		{version: testRelease, want: testRelease},
		{version: testRevision, want: testRevision},
		{version: "v1.2", want: ""},
		{version: testRelease + "+dirty"},
		{version: testRevision, localGit: true},
		{version: testRevision + "+dirty"},
		{version: localVersion},
		{version: "(devel)"},
		{version: testRelease, localGit: true},
	} {
		info := &debug.BuildInfo{Main: debug.Module{Path: frameworkModule, Version: tc.version}}
		if tc.localGit {
			info.Settings = []debug.BuildSetting{{Key: "vcs", Value: "git"}}
		}
		if got := installedVersion(info); got != tc.want {
			t.Errorf("version %q, Git checkout %t: got %q, want %q", tc.version, tc.localGit, got, tc.want)
		}
	}
	for _, main := range []debug.Module{
		{Path: "example.org/other", Version: testRelease},
		{Path: frameworkModule, Version: testRelease, Replace: &debug.Module{Path: "../seagull-rpc"}},
	} {
		if got := installedVersion(&debug.BuildInfo{Main: main}); got != "" {
			t.Errorf("version %q from %q must not select a release", got, main.Path)
		}
	}
}

func TestLocalModulePaths(t *testing.T) {
	root := filepath.Join(t.TempDir(), "app")
	for _, tc := range []struct{ path, want string }{
		{".vendor/sdk", "./.vendor/sdk"},
		{"..sdk", "./..sdk"},
		{"sdk", "./sdk"},
		{"../sdk", "../sdk"},
		{".", "."},
		{"..", ".."},
	} {
		source := moduleSource{dir: filepath.Join(root, tc.path)}
		edits, err := source.edits(root, sdkModule)
		if err != nil {
			t.Fatal(err)
		}
		want := "-replace=" + sdkModule + "=" + tc.want
		if !slices.Contains(edits, want) {
			t.Errorf("edits for %q = %q, want %q", tc.path, edits, want)
		}
	}
}

func TestModuleSources(t *testing.T) {
	proxy := t.TempDir()
	t.Setenv("GONOPROXY", "none")
	t.Setenv("GOSUMDB", "off")
	t.Setenv("GOPROXY", "file://"+filepath.ToSlash(proxy))
	t.Setenv("GOMODCACHE", t.TempDir())
	t.Setenv("GOFLAGS", "-modcacherw")
	writeProxyModule(t, proxy, frameworkModule, testRelease, map[string]string{
		"gen-clients/native/client.json": `{"name":"native","language":"go"}`,
	})

	fw, err := downloadModule(frameworkModule, testRelease)
	if err != nil {
		t.Fatal(err)
	}
	catalog, err := toolkit(fw.dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	native, err := catalog.Lookup("native")
	if err != nil || needsSDK(native, false) {
		t.Fatalf("native generator unexpectedly requires the SDK: %v", err)
	}
	writeProxyModule(t, proxy, sdkModule, testRelease, map[string]string{
		"driver/driver.go":               "package driver\n",
		"frontend/demo/version.txt.tmpl": "[[.SDKVersion]]",
	})

	root := t.TempDir()
	local := filepath.Join(root, "local")
	writeKit(t, local, map[string]string{"go.mod": "module " + frameworkModule + "\n"})
	writeKit(t, root, map[string]string{"go.mod": "module example.org/app\n\nrequire " + frameworkModule + " " + testRelease + "\nreplace " + frameworkModule + " => ./local\n"})
	selected, err := projectModule(root, frameworkModule)
	if err != nil || selected.dir != local || selected.version != "" {
		t.Fatalf("local replace resolved to %+v: %v", selected, err)
	}
	releaseApp := t.TempDir()
	writeKit(t, releaseApp, map[string]string{"go.mod": "module example.org/app\n\nrequire " + frameworkModule + " " + testRelease + "\n"})
	if _, err := goOutput(releaseApp, "mod", "download", frameworkModule); err != nil {
		t.Fatal(err)
	}
	selected, err = projectModule(releaseApp, frameworkModule)
	if err != nil || selected != fw {
		t.Fatalf("pinned app dependency resolved to %+v, want %+v: %v", selected, fw, err)
	}
	for _, source := range []moduleSource{{dir: local}, {version: testRevision}} {
		if _, err := sdkSource(source, ""); err == nil || !strings.Contains(err.Error(), "--driver") {
			t.Fatalf("missing SDK for %+v: got %v, want a local driver hint", source, err)
		}
	}

	sdk, err := sdkSource(fw, "")
	if err != nil || sdk.version != testRelease {
		t.Fatalf("SDK release resolved to %+v: %v", sdk, err)
	}
	plan := newSetup(sdk)
	web := clientgen.Module{
		ID: "pwa", Dir: t.TempDir(), Language: "typescript",
		Frontend: &clientgen.Frontend{To: ".", Templates: []string{"frontend/demo"}},
	}
	if err := plan.plan(root, "example.org/app", "web", web, false); err != nil {
		t.Fatal(err)
	}
	if got := plan.files["clients/apps/web/version.txt"]; got != testRelease {
		t.Fatalf("rendered SDK version %q, want %q", got, testRelease)
	}
	args, err := plan.deps(root, nil)
	want := []string{"-require=" + sdkModule + "@" + testRelease}
	if err != nil || !slices.Equal(args, want) {
		t.Fatalf("pinned SDK produced %v, want %v: %v", args, want, err)
	}
	args, err = fw.edits(root, frameworkModule)
	if err != nil || !slices.Equal(args, []string{"-require=" + frameworkModule + "@" + testRelease}) {
		t.Fatalf("pinned framework produced %v: %v", args, err)
	}
	args, err = (moduleSource{dir: local}).edits(root, frameworkModule)
	if err != nil || !slices.Equal(args, []string{"-require=" + frameworkModule + "@" + localVersion, "-replace=" + frameworkModule + "=./local"}) {
		t.Fatalf("local framework produced %v: %v", args, err)
	}

	sibling := filepath.Join(root, "seagull-rpc-ts")
	writeKit(t, sibling, map[string]string{"driver/driver.go": "package driver\n"})
	sdk, err = sdkSource(moduleSource{dir: local}, "")
	if err != nil || sdk.dir != sibling || sdk.version != "" {
		t.Fatalf("local sibling resolved to %+v: %v", sdk, err)
	}
	sdk, err = sdkSource(moduleSource{version: testRevision}, sibling)
	if err != nil || sdk.dir != sibling || sdk.version != "" {
		t.Fatalf("explicit driver for a revision resolved to %+v: %v", sdk, err)
	}
	missing := filepath.Join(root, "missing")
	sdk, err = sdkSource(fw, missing)
	if err != nil || sdk.dir != missing || sdk.version != "" {
		t.Fatalf("explicit driver resolved to %+v: %v", sdk, err)
	}
	if err = newSetup(sdk).plan(root, "example.org/app", "web", clientgen.Module{Language: "typescript"}, true); err == nil {
		t.Fatal("accepted an explicit driver path without driver.go")
	}
}

func writeProxyModule(t *testing.T, proxy, path, version string, files map[string]string) {
	t.Helper()
	manifest := "module " + path + "\n"
	base := filepath.Join(proxy, filepath.FromSlash(path), "@v")
	info, err := json.Marshal(map[string]string{"Version": version, "Time": "2026-12-30T00:00:00Z"})
	if err != nil {
		t.Fatal(err)
	}
	writeKit(t, base, map[string]string{version + ".mod": manifest, version + ".info": string(info)})

	f, err := os.Create(filepath.Join(base, version+".zip"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	z := zip.NewWriter(f)
	files["go.mod"] = manifest
	for file, content := range files {
		entry, err := z.Create(path + "@" + version + "/" + file)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := entry.Write([]byte(content)); err != nil {
			t.Fatal(err)
		}
	}
	if err = z.Close(); err != nil {
		t.Fatal(err)
	}
}
