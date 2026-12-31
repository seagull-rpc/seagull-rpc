package main

import (
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"github.com/v-grabko1999/seagull-rpc/internal/genconfig"
	"github.com/v-grabko1999/seagull-rpc/internal/roles"
)

//go:embed all:templates
var templates embed.FS

func newProject(dir string, opts map[string]string) error {
	module, framework := opts["module"], opts["framework"]
	onlyGo, apiOnly := opts["go-only"] != "", opts["api-only"] != ""
	if onlyGo && (apiOnly || opts["driver"] != "" || opts["clients"] != "") {
		return errors.New("--go-only already configures the native client without an external driver")
	}
	root, err := filepath.Abs(dir)
	if err != nil {
		return err
	}
	if module == "" {
		module = filepath.Base(root)
	}
	if module == frameworkModule || strings.ContainsAny(module, "\"\n\r\t ") {
		return errors.New("invalid module name")
	}
	fw, err := frameworkSource(root, framework)
	if err != nil {
		return err
	}
	catalog, err := toolkit(fw.dir, opts)
	if err != nil {
		return err
	}
	list := opts["clients"]
	if onlyGo {
		list = "native"
	}
	selected, err := catalog.Select(list)
	if err != nil {
		return err
	}
	var driver moduleSource
	for _, client := range selected {
		if needsSDK(client, apiOnly) {
			driver, err = sdkSource(fw, opts["driver"])
			if err != nil {
				return err
			}
			break
		}
	}
	p := newSetup(driver)
	cfg := genconfig.Config{Clients: map[string]string{}, Services: map[string][]string{}, Methods: map[string][]string{}}
	var names, usage []string
	for _, client := range selected {
		if err = p.plan(root, module, client.Name, client, apiOnly); err != nil {
			return err
		}
		cfg.Clients[client.Name] = client.Language
		names = append(names, client.Name)
		if !apiOnly && client.Usage != "" {
			usage = append(usage, client.Usage)
		}
	}
	if apiOnly {
		usage = []string{"Created the API without a UI. Place custom clients in `clients/apps`."}
	}
	data, err := json.MarshalIndent(cfg, "", "  ")
	if err != nil {
		return err
	}
	p.files["seagull/clients.json"] = string(data) + "\n"
	replace := strings.NewReplacer("@MODULE@", module, "@TARGETS@", strings.Join(names, ","), "@UI@", strings.Join(usage, "\n\n"))
	if err = baseFiles(p.files, replace, false); err != nil {
		return err
	}
	frameworkEdits, err := fw.edits(root, frameworkModule)
	if err != nil {
		return err
	}
	deps, err := p.deps(root, nil)
	if err != nil {
		return err
	}
	if err = emptyTarget(root); err != nil {
		return err
	}
	// A malformed template, a dependency failure or a failed integration test
	// leaves the requested location available for a corrected retry.
	parent := filepath.Dir(root)
	if err = os.MkdirAll(parent, 0755); err != nil {
		return err
	}
	stage, err := os.MkdirTemp(parent, ".seagull-new-*")
	if err != nil {
		return err
	}
	defer os.RemoveAll(stage)
	if err = goCmd(stage, "mod", "init", module); err != nil {
		return err
	}
	args := []string{"mod", "edit", "-tool=" + frameworkModule + "/cmd/seagull", "-tool=" + module + "/cmd/rpcgen"}
	if err = goCmd(stage, append(append(args, frameworkEdits...), deps...)...); err != nil {
		return err
	}
	// Only the public pin belongs in the source tree and build inputs.
	seed, pin, err := newServerKey()
	if err != nil {
		return err
	}
	defer clear(seed)
	if _, found := p.files[publicKeyPath]; found {
		return fmt.Errorf("client template conflicts with %s", publicKeyPath)
	}
	p.files[publicKeyPath] = string(pin)
	if err = create(stage, p.files); err != nil {
		return err
	}
	// Resolve the inputs before generating their dependent packages.
	if err = goCmd(stage, "get", "./contracts", "./internal/service", "./cmd/rpcgen", "./seagull"); err != nil {
		return err
	}
	if err = generate(stage); err != nil {
		return err
	}
	if err = goCmd(stage, "mod", "tidy"); err != nil {
		return err
	}
	if err = goCmd(stage, "test", "./..."); err != nil {
		return err
	}
	if err = emptyTarget(root); err != nil {
		return err
	}
	if _, err = os.Stat(root); os.IsNotExist(err) {
		if err := installServerKey(stage, seed); err != nil {
			return err
		}
		return os.Rename(stage, root)
	}
	// Keep existing checkouts in place. The private seed must never pass
	// through publish, which creates ordinary source files with mode 0644.
	if err := installServerKey(root, seed); err != nil {
		return err
	}
	if err := publish(stage, root); err != nil {
		return errors.Join(err, removeServerKey(root, seed))
	}
	return nil
}

func emptyTarget(root string) error {
	entries, err := os.ReadDir(root)
	if err != nil && !os.IsNotExist(err) {
		return err
	}
	for _, f := range entries {
		if f.Name() != ".git" && f.Name() != ".cgcignore" {
			return fmt.Errorf("directory %s is not empty", root)
		}
	}
	return nil
}

func publish(stage, root string) error {
	files := map[string]string{}
	err := filepath.WalkDir(stage, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		if !d.Type().IsRegular() {
			return fmt.Errorf("expected a regular file at %s", path)
		}
		rel, err := filepath.Rel(stage, path)
		if err != nil {
			return err
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		files[rel] = string(data)
		return nil
	})
	if err != nil {
		return err
	}
	return createFiles(root, files, false)
}

func planAdd(root, module string, names []string, opts map[string]string) (map[string]string, error) {
	services, err := declarations(root, "internal/service")
	if err != nil {
		return nil, err
	}
	contracts, err := declarations(root, "contracts")
	if err != nil {
		return nil, err
	}
	service := names[0]
	if len(names) == 1 {
		if genconfig.ReservedService(service) || services[service] || services["Factory."+service] || contracts[service] {
			return nil, fmt.Errorf("name %s is already in use", service)
		}
		return map[string]string{"internal/service/" + strings.ToLower(service) + ".go": fmt.Sprintf(`package service

import "context"

// %[1]s implements the %[1]s RPC service.
type %[1]s struct{}

// %[1]s constructs the service for the current server or worker.
func (*Factory) %[1]s(context.Context) (*%[1]s, error) { return &%[1]s{}, nil }
`, service)}, nil
	}
	method := names[1]
	if !services[service] {
		return nil, fmt.Errorf("service %s not found", service)
	}
	if services[service+"."+method] || method == "RegisterRPC" {
		return nil, fmt.Errorf("method %s.%s already exists", service, method)
	}
	guard := opts["guard"]
	selected := 0
	for _, key := range []string{"guard", "roles", "public"} {
		if opts[key] != "" {
			selected++
		}
	}
	if selected != 1 {
		return nil, errors.New("choose --public, --roles LIST, or --guard TYPE")
	}
	imports := ""
	if guard == "" {
		imports = "import \"github.com/v-grabko1999/seagull-rpc/rpc\""
		guard = "rpc.Public"
		if list := opts["roles"]; list != "" {
			names, err := roles.Parse(list)
			if err != nil {
				return nil, err
			}
			guard = fmt.Sprintf("rpc.Protected `roles:%q`", strings.Join(names, ","))
		}
	} else if !exported(guard) || !contracts[guard] {
		return nil, fmt.Errorf("unknown guard %s", guard)
	}
	id := service + method
	if contracts[id+"Request"] || contracts[id+"Response"] {
		return nil, fmt.Errorf("name conflict for %s", id)
	}
	filename := strings.ToLower(service+"_"+method) + ".go"
	extra, param, body := "", "", "out.Value=q.Value;return nil"
	description := "copies the request value to the reply."
	switch opts["stream"] {
	case "":
	case "input":
		description = "discards the input stream and returns the request value."
		extra = "\"io\";"
		param = "in io.Reader,"
		body = "_,err:=io.Copy(io.Discard,in);out.Value=q.Value;return err"
	case "duplex":
		description = "echoes the input stream and returns the request value."
		extra = "\"io\";"
		param = "stream rpc.Duplex,"
		body = "_,err:=io.Copy(stream,stream);out.Value=q.Value;return err"
	default:
		return nil, errors.New("--stream expects input or duplex")
	}
	return map[string]string{
		"contracts/" + filename: fmt.Sprintf(`package contracts
%s

// %sRequest carries the arguments for %s.%s.
type %sRequest struct{%s;Value string}

// %sResponse is the reply from %s.%s.
type %sResponse struct{Value string}
`, imports, id, service, method, id, guard, id, service, method, id),
		"internal/service/" + filename: fmt.Sprintf(`package service
import(%s %q; %q)

// %s %s
func(s *%s)%s(r rpc.Request,q *contracts.%sRequest,%s out *contracts.%sResponse)error{%s}
`, extra, module+"/contracts", "github.com/v-grabko1999/seagull-rpc/rpc", method, description, service, method, id, param, id, body),
	}, nil
}

// addAgentGuides is opt-in for existing projects. Once created, guidance is
// owned by the application and is never overwritten by RPC regeneration.
func addAgentGuides(root, module string) error {
	files := map[string]string{}
	if err := baseFiles(files, strings.NewReplacer("@MODULE@", module), true); err != nil {
		return err
	}
	for name := range files {
		if _, err := os.Lstat(filepath.Join(root, name)); err == nil {
			delete(files, name)
		} else if !os.IsNotExist(err) {
			return err
		}
	}
	return create(root, files)
}

func baseFiles(files map[string]string, replace *strings.Replacer, agentsOnly bool) error {
	return fs.WalkDir(templates, "templates", func(path string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() || !strings.HasSuffix(path, ".tmpl") {
			return err
		}
		data, err := templates.ReadFile(path)
		if err != nil {
			return err
		}
		dest := filepath.FromSlash(strings.TrimSuffix(strings.TrimPrefix(path, "templates/"), ".tmpl"))
		if agentsOnly && dest != "AGENTS.md" && !strings.HasPrefix(filepath.ToSlash(dest), ".agents/skills/") {
			return nil
		}
		if _, ok := files[dest]; ok {
			return fmt.Errorf("client template conflicts with %s", dest)
		}
		files[dest] = replace.Replace(string(data))
		return nil
	})
}
