// Command seagull scaffolds a project and maintains its RPC contracts.
package main

import (
	"errors"
	"fmt"
	"go/ast"
	"go/format"
	"go/parser"
	"go/token"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
)

const usage = `seagull new DIR [--module NAME] [--clients LIST] [--framework DIR] [--driver DIR] [--gen-clients DIR] [--api-only | --go-only]
seagull generators [--framework DIR] [--gen-clients DIR]
seagull agents
seagull key init
seagull key rotate
seagull key reset
seagull module NAME
seagull client NAME --generator ID [--gen-clients DIR] [--driver DIR]
seagull client NAME --lang LANGUAGE
seagull client NAME --remove
seagull service NAME --clients LIST|none
seagull clients SERVICE[.METHOD] --clients LIST|none|inherit
seagull contract SERVICE METHOD (--public | --roles LIST | --guard TYPE) [--stream input|duplex] [--clients LIST]
seagull generate
seagull build
seagull check

seagull new myapp --clients pwa,wails3
Inside the application module, run
go tool seagull service Notes --clients pwa,wails
go tool seagull contract Notes Add --public`

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "seagull:", err)
		os.Exit(1)
	}
}
func goCmd(dir string, args ...string) error {
	cmd := exec.Command("go", args...)
	cmd.Dir = dir
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	cmd.Env = append(os.Environ(), "GOWORK=off")
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("go %s: %w", strings.Join(args, " "), err)
	}
	return nil
}
func project() (string, string, error) {
	wd, err := os.Getwd()
	if err != nil {
		return "", "", err
	}
	for {
		if _, err := os.Stat(filepath.Join(wd, "go.mod")); err == nil {
			if _, err := os.Stat(filepath.Join(wd, "seagull/rpcgen.json")); err != nil {
				return "", "", fmt.Errorf("seagull/rpcgen.json not found in %s", wd)
			}
			cmd := exec.Command("go", "list", "-m", "-f", "{{.Path}}")
			cmd.Dir = wd
			cmd.Env = append(os.Environ(), "GOWORK=off")
			data, err := cmd.Output()
			return wd, strings.TrimSpace(string(data)), err
		}
		parent := filepath.Dir(wd)
		if parent == wd {
			return "", "", errors.New("missing application module")
		}
		wd = parent
	}
}
func exported(s string) bool { return token.IsIdentifier(s) && ast.IsExported(s) }
func run(args []string) error {
	if len(args) == 0 || args[0] == "help" || args[0] == "--help" || args[0] == "-h" {
		fmt.Println(usage)
		return nil
	}
	command := args[0]
	var names []string
	opts := map[string]string{}
	for i := 1; i < len(args); i++ {
		arg := args[i]
		if !strings.HasPrefix(arg, "-") {
			names = append(names, arg)
			continue
		}
		key, value, has := strings.Cut(strings.TrimLeft(arg, "-"), "=")
		if _, used := opts[key]; used {
			return fmt.Errorf("duplicate option %s", arg)
		}
		switch {
		case command == "new" && (key == "api-only" || key == "go-only") && !has, command == "contract" && key == "public" && !has, command == "client" && key == "remove" && !has:
			value = "true"
		case (command == "client" && (key == "lang" || key == "generator")),
			(command == "new" || command == "client" || command == "generators") && key == "gen-clients",
			(command == "new" || command == "generators") && key == "framework",
			(command == "new" || command == "client") && key == "driver",
			(command == "new" || command == "clients" || command == "contract" || command == "service") && key == "clients",
			command == "contract" && (key == "guard" || key == "stream" || key == "roles"), command == "new" && key == "module":
			if !has {
				i++
				if i >= len(args) {
					return errors.New(usage)
				}
				value = args[i]
			}
			if value == "" {
				return errors.New(usage)
			}
		default:
			return fmt.Errorf("unknown option %s", arg)
		}
		opts[key] = value
	}
	switch command {
	case "generators":
		if len(names) != 0 {
			return errors.New(usage)
		}
		return listGenerators(opts)
	case "new":
		if len(names) != 1 {
			return errors.New(usage)
		}
		return newProject(names[0], opts)
	case "key":
		if len(names) != 1 || (names[0] != "init" && names[0] != "rotate" && names[0] != "reset") {
			return errors.New("usage: go tool seagull key init, go tool seagull key rotate, or go tool seagull key reset")
		}
	case "module":
		if len(names) != 1 || !token.IsIdentifier(names[0]) || names[0] == "_" || names[0] == "main" || names[0] != strings.ToLower(names[0]) {
			return errors.New("expected a lowercase subpackage name")
		}
	case "client":
		if len(names) != 1 {
			return errors.New(usage)
		}
		if opts["generator"] != "" {
			if opts["lang"] != "" || opts["remove"] != "" {
				return errors.New(usage)
			}
		} else if opts["driver"] != "" || opts["gen-clients"] != "" || (opts["lang"] == "") == (opts["remove"] == "") {
			return errors.New(usage)
		}
	case "clients":
		if len(names) != 1 || opts["clients"] == "" {
			return errors.New(usage)
		}
	case "service", "contract":
		if (command == "service" && len(names) != 1) || (command == "contract" && len(names) != 2) {
			return errors.New(usage)
		}
		for _, n := range names {
			if !exported(n) {
				return fmt.Errorf("%q: expected an exported Go identifier", n)
			}
		}
	case "check", "generate", "build", "agents":
		if len(names) != 0 {
			return errors.New(usage)
		}
	default:
		return errors.New(usage)
	}
	root, module, err := project()
	if err != nil {
		return err
	}
	switch command {
	case "key":
		action := keyAction(names[0])
		if err := changeServerKey(root, action); err != nil {
			return err
		}
		switch action {
		case keyInit:
			fmt.Println("Created the local key pair. You can now run make build.")
		case keyReset:
			fmt.Println("Trust reset. Stop the previous server, run make build, and update the server, clients, and all nodes.")
		case keyRotate:
			fmt.Println("Key rotated. Restart the server. Clients and nodes will verify the new key automatically.")
		}
		return nil
	case "agents":
		return addAgentGuides(root, module)
	case "service", "contract", "clients", "client":
		if opts["generator"] != "" {
			return installGenerator(root, module, names[0], opts)
		}
		return changeClients(root, module, command, names, opts)
	case "module":
		name := names[0]
		dir := filepath.Join("internal", "modules", name)
		if _, err := os.Stat(filepath.Join(root, dir)); !os.IsNotExist(err) {
			return fmt.Errorf("package %s already exists", name)
		}
		return create(root, map[string]string{filepath.Join(dir, name+".go"): fmt.Sprintf(`// Package %[1]s implements the %[1]s module.
package %[1]s

// Module holds the state shared by callers of this module.
type Module struct{}

// New returns a new [Module].
func New() *Module { return &Module{} }
`, name)})
	}
	if err := generate(root); err != nil {
		return err
	}
	if command == "build" {
		return build(root, module)
	}
	if command == "check" {
		return goCmd(root, "test", "./...")
	}
	return nil
}
func generate(root string) error {
	return goCmd(root, "tool", "rpcgen", "-config", "seagull/rpcgen.json")
}

// Only remove empty directories that were absent before a failed install.
// os.Remove leaves anything written concurrently untouched.
func newDirectories(root string, files map[string]string) func() {
	missing := map[string]bool{}
	for name := range files {
		if !filepath.IsLocal(name) {
			continue
		}
		for parent := filepath.Dir(name); parent != "."; parent = filepath.Dir(parent) {
			path := filepath.Join(root, parent)
			if _, err := os.Lstat(path); !os.IsNotExist(err) {
				break
			}
			missing[path] = true
		}
	}
	return func() {
		names := make([]string, 0, len(missing))
		for name := range missing {
			names = append(names, name)
		}
		sort.Sort(sort.Reverse(sort.StringSlice(names)))
		for _, dir := range names {
			if info, err := os.Lstat(dir); err == nil && info.IsDir() {
				_ = os.Remove(dir)
			}
		}
	}
}

// Never rewrite a user's Go file. Each new service and method owns a file.
func create(root string, files map[string]string) error { return createFiles(root, files, true) }

func createFiles(root string, files map[string]string, formatGo bool) (err error) {
	for name, src := range files {
		if !filepath.IsLocal(name) || name != filepath.Clean(name) {
			return fmt.Errorf("invalid path %q", name)
		}
		for parent := filepath.Dir(name); parent != "."; parent = filepath.Dir(parent) {
			info, statErr := os.Lstat(filepath.Join(root, parent))
			if os.IsNotExist(statErr) {
				continue
			}
			if statErr != nil {
				return statErr
			}
			if !info.IsDir() {
				return fmt.Errorf("expected a directory without symbolic links: %s", parent)
			}
		}
		if formatGo && strings.HasSuffix(name, ".go") {
			body, err := format.Source([]byte(src))
			if err != nil {
				return fmt.Errorf("%s: %w", name, err)
			}
			files[name] = string(body)
		}
		if _, err := os.Lstat(filepath.Join(root, name)); !os.IsNotExist(err) {
			return fmt.Errorf("refusing to overwrite %s", name)
		}
	}
	created := make(map[string]string, len(files))
	defer func() {
		if err != nil {
			err = errors.Join(err, removeCreated(root, created))
		}
	}()
	for name, src := range files {
		path := filepath.Join(root, name)
		if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
			return err
		}
		file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0644)
		if err != nil {
			return err
		}
		n, err := file.WriteString(src)
		created[name] = src[:n]
		closeErr := file.Close()
		if err != nil {
			return err
		}
		if closeErr != nil {
			return closeErr
		}
		fmt.Println(name)
	}
	return nil
}

// Check the source, including methods added by hand, before creating files.
func declarations(root, dir string) (map[string]bool, error) {
	files, err := filepath.Glob(filepath.Join(root, dir, "*.go"))
	if err != nil {
		return nil, err
	}
	set := map[string]bool{}
	for _, file := range files {
		if filepath.Base(file) == "api_gen.go" || strings.HasSuffix(file, "_test.go") {
			continue
		}
		f, err := parser.ParseFile(token.NewFileSet(), file, nil, 0)
		if err != nil {
			return nil, err
		}
		for _, decl := range f.Decls {
			switch d := decl.(type) {
			case *ast.GenDecl:
				for _, spec := range d.Specs {
					if t, ok := spec.(*ast.TypeSpec); ok {
						set[t.Name.Name] = true
					}
				}
			case *ast.FuncDecl:
				if d.Recv == nil {
					continue
				}
				t := d.Recv.List[0].Type
				if ptr, ok := t.(*ast.StarExpr); ok {
					t = ptr.X
				}
				if id, ok := t.(*ast.Ident); ok {
					set[id.Name+"."+d.Name.Name] = true
				}
			}
		}
	}
	return set, nil
}
