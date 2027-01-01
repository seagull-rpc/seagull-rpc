package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	appTemplates "github.com/seagull-rpc/seagull-app-templates"

	"github.com/seagull-rpc/seagull-rpc/internal/clientgen"
	"github.com/seagull-rpc/seagull-rpc/internal/genconfig"
)

// Code generation for a language and the application scaffold are separate.
// Only a project with a browser API imports the external JS/TS drivers.
func browserDrivers(drivers []string) string {
	return `package main

import "github.com/seagull-rpc/seagull-rpc-ts/driver"

func init() {
 drivers = append(drivers, ` + strings.Join(drivers, ", ") + `)
}
`
}

func toolkit(fw string, opts map[string]string) (clientgen.Catalog, error) {
	stock := filepath.Join(fw, "gen-clients")
	catalog, err := clientgen.Discover(stock)
	if err != nil {
		return catalog, err
	}
	if err := catalog.AddTemplates(appTemplates.FS(), stock); err != nil {
		return catalog, err
	}
	if extra := opts["gen-clients"]; extra != "" {
		path, err := filepath.Abs(extra)
		if err != nil {
			return clientgen.Catalog{}, err
		}
		if err := catalog.AddDirectory(path); err != nil {
			return catalog, err
		}
	}
	return catalog, nil
}

func listGenerators(opts map[string]string) error {
	var fw moduleSource
	var err error
	root, _, projectErr := project()
	if projectErr == nil && opts["framework"] == "" {
		fw, err = projectModule(root, frameworkModule)
	} else {
		fw, err = frameworkSource(".", opts["framework"])
	}
	if err != nil {
		return err
	}
	catalog, err := toolkit(fw.dir, opts)
	if err != nil {
		return err
	}
	for _, m := range catalog.Modules {
		def := ""
		if m.Default {
			def = " (default)"
		}
		fmt.Printf("%s\t%s\t%s\t%s%s\n", m.ID, m.Name, m.Language, m.Description, def)
	}
	return nil
}

func browserAPI(language string) bool { return language == "typescript" || language == "javascript" }

func needsSDK(m clientgen.Module, apiOnly bool) bool {
	return browserAPI(m.Language) || !apiOnly && m.Frontend != nil
}

type setup struct {
	files    map[string]string
	requires map[string]string
	driver   moduleSource
}

func newSetup(driver moduleSource) *setup {
	return &setup{files: map[string]string{}, requires: map[string]string{}, driver: driver}
}

func (p *setup) plan(root, mod, name string, m clientgen.Module, apiOnly bool) error {
	if !genconfig.ValidClientName(name) {
		return fmt.Errorf("invalid client name %q", name)
	}
	if browserAPI(m.Language) {
		if _, err := os.Stat(filepath.Join(p.driver.dir, "driver", "driver.go")); err != nil {
			return fmt.Errorf("set --driver to the seagull-rpc-ts directory: %w", err)
		}
		version := p.driver.version
		if version == "" {
			version = localVersion
		}
		p.requires[sdkModule] = version
		p.files["cmd/rpcgen/browser.go"] = browserDrivers([]string{"driver.TypeScript{}", "driver.JavaScript{}"})
	}
	if apiOnly {
		return nil
	}
	for dep, ver := range m.Requires {
		if prev, ok := p.requires[dep]; ok && prev != ver {
			return fmt.Errorf("incompatible requirements for %s: %s and %s", dep, prev, ver)
		}
		p.requires[dep] = ver
	}
	m.SDKVersion = p.driver.version
	return m.Render(root, mod, p.driver.dir, name, p.files)
}

func (p *setup) deps(root string, existing map[string]string) ([]string, error) {
	var args []string
	for _, path := range slices.Sorted(maps.Keys(p.requires)) {
		if _, ok := existing[path]; ok {
			continue
		}
		if path == sdkModule && p.driver.dir != "" && p.driver.version == "" {
			rel, err := clientgen.RelativePath(root, p.driver.dir)
			if err != nil {
				return nil, err
			}
			args = append(args, "-replace="+path+"="+rel)
		}
		args = append(args, "-require="+path+"@"+p.requires[path])
	}
	return args, nil
}

func goOutput(root string, args ...string) ([]byte, error) {
	c := exec.Command("go", args...)
	c.Dir = root
	c.Env = append(os.Environ(), "GOWORK=off")
	b, err := c.Output()
	if x, ok := err.(*exec.ExitError); ok {
		detail := bytes.TrimSpace(x.Stderr)
		if len(detail) == 0 {
			detail = bytes.TrimSpace(b)
		}
		if len(detail) != 0 {
			return nil, fmt.Errorf("go %s: %s", strings.Join(args, " "), detail)
		}
		return nil, fmt.Errorf("go %s: %w", strings.Join(args, " "), err)
	}
	return b, err
}

// Installing a generator in an existing application never rewrites main.go,
// a Makefile, or a developer's client. Dependency edits live in an alternate
// modfile until the new API and dependency graph can be resolved together.
func installGenerator(root, mod, name string, opts map[string]string) (err error) {
	path := filepath.Join(root, "seagull", "clients.json")
	before, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	cfg, err := genconfig.Parse(path, before)
	if err != nil {
		return err
	}
	framework, err := projectModule(root, frameworkModule)
	if err != nil {
		return err
	}
	toolkit, err := toolkit(framework.dir, opts)
	if err != nil {
		return err
	}
	m, err := toolkit.Lookup(opts["generator"])
	if err != nil {
		return err
	}
	if lang, exists := cfg.Clients[name]; exists && lang != m.Language {
		return fmt.Errorf("%s: existing API uses %s, generator expects %s", name, lang, m.Language)
	}
	data, err := goOutput(root, "mod", "edit", "-json")
	if err != nil {
		return err
	}
	var gm struct {
		Require []struct{ Path, Version string }
	}
	if err = json.Unmarshal(data, &gm); err != nil {
		return err
	}
	existing := map[string]string{}
	for _, r := range gm.Require {
		existing[r.Path] = r.Version
	}
	var driver moduleSource
	if needsSDK(m, false) {
		if _, present := existing[sdkModule]; present && opts["driver"] == "" {
			driver, err = projectModule(root, sdkModule)
		} else {
			driver, err = sdkSource(framework, opts["driver"])
		}
		if err != nil {
			return err
		}
	}
	p := newSetup(driver)
	if err = p.plan(root, mod, name, m, false); err != nil {
		return err
	}
	if version, present := existing[sdkModule]; present && browserAPI(m.Language) && opts["driver"] != "" {
		// Keep the selected requirement while applying the explicit local SDK.
		p.requires[sdkModule] = version
		delete(existing, sdkModule)
	}
	// Generators can add files to the shared cmd/server directory. Check the full plan
	// before writing any files.
	for _, file := range slices.Sorted(maps.Keys(p.files)) {
		entry := filepath.ToSlash(file)
		if !strings.HasPrefix(entry, "cmd/server/") {
			continue
		}
		if _, statErr := os.Lstat(filepath.Join(root, file)); os.IsNotExist(statErr) {
			continue
		} else if statErr != nil {
			return statErr
		}
		collision := fmt.Errorf("generator %s uses shared entry point %s, which is already in use", m.ID, entry)
		if _, exists := cfg.Clients[name]; exists {
			return collision
		}
		return fmt.Errorf("%w. To create an API-only client, run go tool seagull client %s --lang %s", collision, name, m.Language)
	}
	if browserAPI(m.Language) {
		if err = planBrowserRegistration(root, m.Language, p.files); err != nil {
			return err
		}
	}
	if _, apiExists := cfg.Clients[name]; apiExists && len(p.files) == 0 {
		return fmt.Errorf("client %s already exists", name)
	}
	cfg.Clients[name] = m.Language
	after, err := json.MarshalIndent(cfg, "", "  ")
	if err != nil {
		return err
	}
	after = append(after, '\n')
	deps, err := p.deps(root, existing)
	if err != nil {
		return err
	}
	cleanup := newDirectories(root, p.files)
	defer func() {
		if err != nil {
			cleanup()
		}
	}()
	if err = create(root, p.files); err != nil {
		return err
	}
	var generated bool
	defer func() {
		if err == nil {
			return
		}
		err = errors.Join(err, removeCreated(root, p.files))
		if generated {
			err = errors.Join(err, generate(root))
		}
	}()
	if err = replaceFile(path, before, after); err != nil {
		return err
	}
	defer func() {
		if err != nil {
			if restore := replaceFile(path, after, before); restore != nil {
				generated = false
				err = errors.Join(err, restore)
			}
		}
	}()
	if len(deps) == 0 {
		return generate(root)
	}
	return installDependencies(root, deps, &generated)
}

func installDependencies(root string, deps []string, generated *bool) error {
	mod, sum := filepath.Join(root, "go.mod"), filepath.Join(root, "go.sum")
	oldMod, err := os.ReadFile(mod)
	if err != nil {
		return err
	}
	oldSum, err := os.ReadFile(sum)
	missing := os.IsNotExist(err)
	if err != nil && !missing {
		return err
	}
	f, err := os.CreateTemp(root, ".seagull-*.mod")
	if err != nil {
		return err
	}
	alt := f.Name()
	altSum := strings.TrimSuffix(alt, ".mod") + ".sum"
	defer os.Remove(alt)
	defer os.Remove(altSum)
	if _, err = f.Write(oldMod); err != nil {
		f.Close()
		return err
	}
	if err = f.Close(); err != nil {
		return err
	}
	if err = os.WriteFile(altSum, oldSum, 0600); err != nil {
		return err
	}
	run := func(args ...string) error {
		cmd := exec.Command("go", args...)
		cmd.Dir = root
		cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
		flags := os.Getenv("GOFLAGS") + " " + strconv.Quote("-modfile="+alt)
		cmd.Env = append(os.Environ(), "GOWORK=off", "GOFLAGS="+flags)
		if err := cmd.Run(); err != nil {
			return fmt.Errorf("go %s: %w", strings.Join(args, " "), err)
		}
		return nil
	}
	if err = run(append([]string{"mod", "edit"}, deps...)...); err != nil {
		return err
	}
	if err = run("get", "./cmd/rpcgen"); err != nil {
		return err
	}
	// Do not pass -modfile to the generator. Its go/packages queries also
	// run outside the module when discovering the toolchain.
	tmp, err := os.MkdirTemp("", "seagull-rpcgen-*")
	if err != nil {
		return err
	}
	defer os.RemoveAll(tmp)
	binary := filepath.Join(tmp, "rpcgen.exe")
	if err = run("build", "-o", binary, "./cmd/rpcgen"); err != nil {
		return err
	}
	generator := exec.Command(binary, "-config", "seagull/rpcgen.json")
	generator.Dir = root
	generator.Env = append(os.Environ(), "GOWORK=off")
	generator.Stdout, generator.Stderr = os.Stdout, os.Stderr
	if err = generator.Run(); err != nil {
		return fmt.Errorf("rpcgen: %w", err)
	}
	*generated = true
	if err = run("mod", "tidy"); err != nil {
		return err
	}
	newMod, err := os.ReadFile(alt)
	if err != nil {
		return err
	}
	newSum, err := os.ReadFile(altSum)
	if err != nil {
		return err
	}
	if err = replaceFile(mod, oldMod, newMod); err != nil {
		return err
	}
	if missing {
		err = create(root, map[string]string{"go.sum": string(newSum)})
	} else if !bytes.Equal(oldSum, newSum) {
		err = replaceFile(sum, oldSum, newSum)
	}
	if err != nil {
		return errors.Join(err, replaceFile(mod, newMod, oldMod))
	}
	return nil
}

// planBrowserRegistration asks the application's generator directly. An
// import in go.mod says nothing about which drivers main actually installs.
func planBrowserRegistration(root, language string, files map[string]string) error {
	raw, err := goOutput(root, "tool", "rpcgen", "-languages")
	if err != nil {
		return err
	}
	var active []string
	if err := json.Unmarshal(raw, &active); err != nil {
		return fmt.Errorf("go tool rpcgen -languages: %w", err)
	}
	const original = "cmd/rpcgen/browser.go"
	delete(files, original)
	if slices.Contains(active, language) {
		return nil
	}
	target := original
	if _, err := os.Lstat(filepath.Join(root, target)); err == nil {
		target = "cmd/rpcgen/browser_" + language + ".go"
	} else if !os.IsNotExist(err) {
		return err
	}
	// New projects get both drivers. A custom project may already supply
	// one of them; in that case add just the one missing registration.
	var missing []string
	for _, name := range []string{"TypeScript", "JavaScript"} {
		if !slices.Contains(active, strings.ToLower(name)) {
			missing = append(missing, "driver."+name+"{}")
		}
	}
	files[target] = browserDrivers(missing)
	return nil
}
