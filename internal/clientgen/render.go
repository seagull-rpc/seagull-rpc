package clientgen

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"text/template"

	"golang.org/x/mod/modfile"

	"github.com/seagull-rpc/seagull-rpc/internal/genconfig"
)

// Render only plans files. The caller preflights the entire set and owns
// exclusive creation, module resolution, policy changes and rollback.
func (m Module) Render(project, module, driver, name string, files map[string]string) error {
	if !genconfig.ValidClientName(name) {
		return fmt.Errorf("invalid client name %q", name)
	}
	base := filepath.Join("clients", "apps", name)
	skill := "seagull-client-" + strings.ReplaceAll(name, "_", "-")
	values := map[string]any{"Name": name, "Module": module, "Generator": m.ID, "Skill": skill, "SDKVersion": m.SDKVersion}
	for _, target := range []struct{ src, dst string }{{"client", base}, {"command", filepath.Join("cmd", name)}, {"server", filepath.Join("cmd", "server")}, {"skill", filepath.Join(".agents", "skills", skill)}} {
		dir := filepath.Join(m.Dir, target.src)
		var statErr error
		if m.source != nil {
			_, statErr = fs.Stat(m.source, target.src)
		} else {
			_, statErr = os.Lstat(dir)
		}
		if errors.Is(statErr, fs.ErrNotExist) {
			continue
		}
		if target.src == "command" && (name == "nodes" || name == "server" || name == "rpcgen") {
			return fmt.Errorf("entry point cmd/%s is reserved", name)
		}
		if target.src == "skill" && (len(skill) > 64 || !skillName.MatchString(skill)) {
			return fmt.Errorf("client name %q cannot be used as a skill name", name)
		}
		if err := m.render(target.src, dir, target.dst, values, files); err != nil {
			return err
		}
	}
	if fe := m.Frontend; fe != nil {
		if fe.Workspace != "" {
			if err := m.renderWorkspace(project, driver, fe.Workspace, module, files); err != nil {
				return err
			}
		}
		dst := filepath.Join(base, filepath.FromSlash(fe.To))
		frontend := filepath.Join(project, dst)
		var rel string
		if m.SDKVersion == "" {
			var err error
			rel, err = RelativePath(frontend, driver)
			if err != nil {
				return err
			}
		}
		logo, err := RelativePath(frontend, filepath.Join(project, "clients", "shared", "assets", "logo.svg"))
		if err != nil {
			return err
		}
		args := maps.Clone(fe.Options)
		if args == nil {
			args = map[string]any{}
		}
		maps.Copy(args, values)
		args["Driver"] = rel
		args["SharedLogo"] = logo
		for _, source := range fe.Templates {
			if err := m.renderFrontend(driver, source, dst, args, files); err != nil {
				return fmt.Errorf("%s: check the --driver directory: %w", m.ID, err)
			}
		}
	}
	return nil
}

func (m Module) render(path, directory, dest string, values map[string]any, files map[string]string) error {
	if m.source == nil {
		return renderTree(directory, dest, values, files)
	}
	info, err := fs.Stat(m.source, path)
	if err != nil {
		return err
	}
	if !info.IsDir() {
		return fmt.Errorf("expected template directory %s", path)
	}
	source, err := fs.Sub(m.source, path)
	if err != nil {
		return err
	}
	return renderFS(source, dest, values, files)
}

// renderFrontend uses the bundled files for standard clients. A custom
// manifest may reuse a standard SDK subtree that has moved into the catalog.
func (m Module) renderFrontend(driver, source, dest string, values map[string]any, files map[string]string) error {
	matches := func(prefix string) bool {
		return source == prefix || strings.HasPrefix(source, prefix+"/")
	}
	if m.source != nil && matches("frontend/"+m.ID) {
		return m.render(source, "", dest, values, files)
	}
	directory := filepath.Join(driver, filepath.FromSlash(source))
	for prefix, embedded := range m.frontendSources {
		if !matches(prefix) {
			continue
		}
		base := filepath.Join(driver, filepath.FromSlash(prefix))
		info, err := os.Lstat(base)
		if errors.Is(err, fs.ErrNotExist) {
			if err := validateSDKTree(driver); err != nil {
				return err
			}
			return (Module{source: embedded}).render(source, "", dest, values, files)
		}
		if err != nil {
			return err
		}
		if !info.IsDir() {
			return fmt.Errorf("expected template directory %s", base)
		}
		before := len(files)
		if err := renderTree(directory, dest, values, files); err != nil {
			return err
		}
		if len(files) == before {
			return fmt.Errorf("%s: expected at least one .tmpl file", directory)
		}
		return nil
	}
	return renderTree(directory, dest, values, files)
}

// A missing subtree is expected only in a valid SDK checkout or module archive.
func validateSDKTree(driver string) error {
	// The SDK root is selected by the user and may be a symlink. Its
	// contents still have to satisfy the regular directory and file rules.
	info, err := os.Stat(driver)
	if err != nil {
		return err
	}
	if !info.IsDir() {
		return fmt.Errorf("expected SDK directory %s", driver)
	}
	for _, dir := range []string{filepath.Join(driver, "frontend"), filepath.Join(driver, "driver")} {
		info, err := os.Lstat(dir)
		if err != nil {
			return err
		}
		if !info.IsDir() {
			return fmt.Errorf("expected SDK directory %s", dir)
		}
	}
	for _, name := range []string{"go.mod", "driver/driver.go"} {
		path := filepath.Join(driver, name)
		info, err := os.Lstat(path)
		if err != nil {
			return err
		}
		if !info.Mode().IsRegular() {
			return fmt.Errorf("expected a regular SDK file at %s", path)
		}
	}
	path := filepath.Join(driver, "go.mod")
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	if modfile.ModulePath(data) != "github.com/seagull-rpc/seagull-rpc-ts" {
		return fmt.Errorf("%s: expected a Seagull TypeScript SDK module", path)
	}
	return nil
}

// Workspace templates are independent of client names. Keep existing project files when
// adding another client.
func (m Module) renderWorkspace(project, driver, source, module string, files map[string]string) error {
	shared := map[string]string{}
	if err := m.renderFrontend(driver, source, ".", map[string]any{"Module": module}, shared); err != nil {
		return err
	}
	for rel, body := range shared {
		if filepath.Dir(rel) != "." && !strings.HasPrefix(filepath.ToSlash(rel), "shared/") {
			return fmt.Errorf("workspace: %s must be under clients/shared or in the root of clients", rel)
		}
		target := filepath.Join("clients", rel)
		if prev, ok := files[target]; ok && prev != body {
			return fmt.Errorf("conflicting shared templates for %s", target)
		}
		if info, err := os.Lstat(filepath.Join(project, target)); err == nil {
			if !info.Mode().IsRegular() {
				return fmt.Errorf("workspace: expected file %s", target)
			}
			continue
		} else if !os.IsNotExist(err) {
			return err
		}
		files[target] = body
	}
	return nil
}

func renderTree(dir, dest string, values map[string]any, files map[string]string) error {
	info, err := os.Lstat(dir)
	if err != nil {
		return err
	}
	if !info.IsDir() {
		return fmt.Errorf("expected template directory %s", dir)
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return err
	}
	defer root.Close()
	return renderFS(root.FS(), dest, values, files)
}

func renderFS(src fs.FS, dest string, values map[string]any, files map[string]string) error {
	return fs.WalkDir(src, ".", func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			return nil
		}
		if !entry.Type().IsRegular() {
			return fmt.Errorf("expected regular template file %s", path)
		}
		rel, ok := strings.CutSuffix(path, ".tmpl")
		if !ok {
			return nil
		}
		if !validPath(rel) || rel == "." {
			return fmt.Errorf("invalid template path %q", path)
		}
		target := filepath.Join(dest, filepath.FromSlash(rel))
		if _, duplicate := files[target]; duplicate {
			return fmt.Errorf("two templates produce %s", target)
		}
		data, err := fs.ReadFile(src, path)
		if err != nil {
			return err
		}
		tmpl, err := template.New(path).Delims("[[", "]]").Option("missingkey=error").Parse(string(data))
		if err != nil {
			return err
		}
		var body bytes.Buffer
		if err = tmpl.Execute(&body, values); err != nil {
			return err
		}
		files[target] = body.String()
		return nil
	})
}

// RelativePath returns a slash-separated path suitable for a local Go
// replacement or a frontend import. Hidden directories need an explicit
// "./" prefix just like any other child directory.
func RelativePath(dir, target string) (string, error) {
	rel, err := filepath.Rel(dir, target)
	if err != nil {
		return "", err
	}
	rel = filepath.ToSlash(rel)
	if rel != "." && rel != ".." && !strings.HasPrefix(rel, "../") {
		rel = "./" + rel
	}
	return rel, nil
}
