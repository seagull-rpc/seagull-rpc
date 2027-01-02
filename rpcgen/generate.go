package rpcgen

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"go/types"
	"log"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"golang.org/x/tools/go/packages"

	"github.com/seagull-rpc/seagull-rpc/internal/genconfig"
)

// Main runs the generator command with the built-in Go driver and extra.
// It parses command-line flags and exits on error. With -languages it lists
// languages without loading project packages or writing files.
func Main(extra ...Language) {
	file := flag.String("config", "seagull/rpcgen.json", "project binding configuration")
	languages := flag.Bool("languages", false, "list available client languages as JSON")
	flag.Parse()
	// Query the configured generator itself. No project package is loaded
	// and no output is modified, even while adding the first browser client.
	if *languages {
		if err := json.NewEncoder(os.Stdout).Encode(slices.Sorted(maps.Keys(languageDrivers(extra)))); err != nil {
			log.Fatal(err)
		}
		return
	}
	ps, services, contracts := loadConfig(*file)
	policy, err := genconfig.Load("clients.json")
	if err != nil {
		log.Fatal(err)
	}
	b := builder{policy: policy, seen: map[string]bool{}, targets: map[string]*target{}}
	skip := stubs(ps)
	b.services(services, skip)
	application, err := b.tree.applicationFiles()
	if err != nil {
		log.Fatal(err)
	}
	b.incoming(contracts, skip)
	drivers := languageDrivers(extra)
	order := slices.Sorted(maps.Keys(policy.Clients))
	for _, name := range order {
		lang := policy.Clients[name]
		d := drivers[lang]
		if d == nil {
			log.Fatalf("%s: register the %q driver in cmd/rpcgen", name, lang)
		}
		c := Client{Name: name, GeneratedDir: cfg.Generated, ClientsDir: cfg.ClientsDir}
		rt, err := d.Runtime(c)
		if err != nil {
			log.Fatal(err)
		}
		if rt.Execution != Local && rt.Execution != Virtual {
			log.Fatalf("invalid execution mode: %s", lang)
		}
		b.targets[name] = &target{c, d, rt}
	}
	for _, m := range b.methods {
		b.selectMethod(m.name, m.direction, m.spec)
	}
	for key := range policy.Services {
		if !b.seen[key] {
			log.Fatalf("unknown service %s", key)
		}
	}
	for key := range policy.Methods {
		if !b.seen[key] {
			log.Fatalf("unknown method %s", key)
		}
	}
	files := append(append(b.files(), b.dependencyGraph()), application...)
	for _, name := range order {
		t := b.targets[name]
		out, err := t.driver.Generate(t.client, t.runtime)
		if err != nil {
			log.Fatal(err)
		}
		files = append(files, t.runtime.Files...)
		files = append(files, out...)
	}
	pending, err := prepareOutputs(files)
	if err != nil {
		log.Fatal(err)
	}
	for _, warning := range b.tree.warnings() {
		fmt.Fprintln(os.Stderr, warning)
	}
	if err := publishOutputs(pending); err != nil {
		log.Fatal(err)
	}
}

func languageDrivers(extra []Language) map[string]Language {
	drivers := map[string]Language{"go": goLanguage{}}
	for _, driver := range extra {
		name := driver.Name()
		if name == "" || drivers[name] != nil {
			log.Fatalf("invalid or duplicate language %q", name)
		}
		drivers[name] = driver
	}
	return drivers
}

type target struct {
	client  Client
	driver  Language
	runtime Runtime
}
type clientMethod struct {
	name      string
	direction Direction
	spec      method
}

type builder struct {
	admission             map[string][]string
	tree                  *assembly
	policy                genconfig.Config
	seen                  map[string]bool
	targets               map[string]*target
	methods               []clientMethod
	server, steps, remote bytes.Buffer
}

// Select before invoking a language. The virtual server runs only the plans
// actually needed by at least one client that cannot run Go locally.
func (b *builder) selectMethod(name string, dir Direction, x method) {
	b.seen[x.key] = true
	_, short, _ := strings.Cut(x.key, ".")
	m := Method{Name: short, Key: x.key, Request: x.q, Response: x.res}
	switch x.binding {
	case "BindStream":
		m.Stream = Input
	case "BindDuplex":
		m.Stream = Duplex
	}
	names := b.policy.Targets(x.key)
	if len(names) == 0 {
		return
	}
	if len(x.client) > 0 {
		m.Prepare = "Prepare" + name + short
		fmt.Fprintf(&b.steps, "// %s runs the client steps for %s on q.\n// It returns the first error and may modify q before returning.\n", m.Prepare, x.key)
		fmt.Fprintf(&b.steps, "func %s(s *contracts.ClientContext,r rpc.Request,q *contracts.%s)error{\n", m.Prepare, x.q.Obj().Name())
		emit(&b.steps, x.client)
		b.steps.WriteString("return nil}\n")
	}
	virtualNeeded := false
	for _, id := range names {
		t := b.targets[id]
		m.Route = t.runtime.Execution.route(x.key, x.client)
		virtualNeeded = virtualNeeded || m.Route != m.Key
		svcs := t.client.Services
		if len(svcs) == 0 || svcs[len(svcs)-1].Name != name {
			svcs = append(svcs, Service{Name: name, Direction: dir})
		}
		s := &svcs[len(svcs)-1]
		s.Methods = append(s.Methods, m)
		t.client.Services = svcs
	}
	if virtualNeeded {
		bind := "Bind"
		if dir != ToServer {
			bind = "BindPrepare"
		}
		fmt.Fprintf(&b.remote, "virtual.%s(layer,%q,%q,steps.%s)\n", bind, Virtual.route(x.key, x.client), x.key, m.Prepare)
	}
}

func (b *builder) files() []File {
	var attach bytes.Buffer
	attach.WriteString("// AttachVirtual registers the client steps needed by clients that cannot run Go.\n")
	attach.WriteString("func AttachVirtual(reg *rpc.Registry){\n")
	if b.remote.Len() > 0 {
		attach.WriteString("layer:=virtual.New(reg,contracts.NewClientContext)\n")
		attach.Write(b.remote.Bytes())
	}
	attach.WriteString("}\n")
	file := func(pkg, name, purpose string, body *bytes.Buffer) File {
		return File{filepath.Join(cfg.Generated, pkg, name+"_gen.go"), goFile(pkg, purpose, body).Bytes()}
	}
	return []File{
		file("server", "virtual", "Server-side client steps for virtual clients.", &attach),
		file("server", "services", "Package server assembles the application's RPC services and their registration.", &b.server),
		file("steps", "prepare", "Package steps runs the contract's client-side steps for Go and virtual clients.", &b.steps),
	}
}

// A public RPC has contract DTOs. Other exported methods (including Close)
// belong to the Go component. Keep validating malformed RPC signatures as
// soon as a method takes a contract pointer and an RPC request.
func rpcCandidate(m *types.Func) bool {
	if !m.Exported() || m.Name() == "RegisterRPC" {
		return false
	}
	p := m.Signature().Params()
	if p.Len() < 2 || types.Unalias(p.At(0).Type()).String() != cfg.Library+"/rpc.Request" {
		return false
	}
	for i := 1; i < p.Len(); i++ {
		ptr, ok := types.Unalias(p.At(i).Type()).(*types.Pointer)
		if !ok {
			continue
		}
		if t, ok := types.Unalias(ptr.Elem()).(*types.Named); ok && t.Obj().Pkg() != nil && t.Obj().Pkg().Path() == cfg.contractImport {
			return true
		}
	}
	return false
}

func (b *builder) services(services *packages.Package, skip skipped) {
	b.tree = newAssembly(services.Types, services.Fset, services.Module.Path)
	if err := b.tree.declaredNodes(services); err != nil {
		log.Fatal(err)
	}
	if err := b.tree.prepare(); err != nil {
		log.Fatal(err)
	}
	server := &b.server
	for _, name := range slices.Sorted(maps.Keys(b.tree.roots)) {
		n := b.tree.roots[name].typ
		b.seen[name] = true
		fmt.Fprintf(server, "// Bind%s returns a service that registers s's RPC methods and contract checks.\n// The caller owns s. Bind%s panics if s is nil.\n", name, name)
		fmt.Fprintf(server, "func Bind%s(s *service.%s)rpc.Service {if s==nil{panic(%q)};return rpc.ServiceFunc(func(reg *rpc.Registry){\n", name, name, "rpcgen: missing implementation of "+name)
		b.tree.emitRequirements(server, name)
		for i := 0; i < n.NumMethods(); i++ {
			m := n.Method(i)
			if !rpcCandidate(m) {
				continue
			}
			spec := describe(name, m, skip, "Server")
			q, res, key, binding := spec.q, spec.res, spec.key, spec.binding
			if len(spec.roles) > 0 {
				fmt.Fprintf(server, "reg.RequireRoles(%q", key)
				for _, role := range spec.roles {
					fmt.Fprintf(server, ",%q", role)
				}
				server.WriteString(")\n")
			}
			serverPlan := spec.server
			admission := skip.plan(q, "Admission")
			if err := checkAdmissionService(admission, types.NewPointer(n)); err != nil {
				log.Fatalf("%s: %v", key, err)
			}
			b.seen[spec.key] = true
			if skip[m] && len(serverPlan) == 0 && len(admission) == 0 {
				continue
			}
			request, response := q.Obj().Name(), res.Obj().Name()
			if len(admission) != 0 {
				if b.admission == nil {
					b.admission = map[string][]string{}
				}
				b.admission[name] = append(b.admission[name], key)
				fmt.Fprintf(server, "rpc.BeforeRoute(reg,%q,func(r rpc.Request,q *contracts.%s)error{\n", key, request)
				// Preserve the contract's validation error precedence on denial.
				// No executor (and no other middleware) runs on this branch.
				var validation []step
				for _, step := range serverPlan {
					if step.method != nil && (step.method.Name() == "Prepare" || step.method.Name() == "Validate") {
						validation = append(validation, step)
					}
				}
				if len(validation) > 0 {
					server.WriteString("if denied:=func()error{\n")
					emit(server, admission)
					server.WriteString("return nil}();denied!=nil{\nif !rpc.IsAccessDenied(denied){return denied}\n")
					emit(server, validation)
					server.WriteString("return denied}\n")
				} else {
					emit(server, admission)
				}
				server.WriteString("return nil\n})\n")
			}
			if binding == "Bind" {
				fmt.Fprintf(server, "rpc.Bind(reg,%q,func(r rpc.Request,q *contracts.%s,out *contracts.%s)error{\n", key, request, response)
				emit(server, serverPlan)
				fmt.Fprintf(server, "return s.%s(r,q,out)\n})\n", m.Name())
			} else {
				fmt.Fprintf(server, "rpc.%s(reg,%q,s.%s", binding, key, m.Name())
				if len(serverPlan) > 0 {
					fmt.Fprintf(server, ",func(r rpc.Request,q *contracts.%s)error{\n", request)
					emit(server, serverPlan)
					server.WriteString("return nil\n}")
				}
				server.WriteString(")\n")
			}
			b.methods = append(b.methods, clientMethod{name, ToServer, spec})
		}
		server.WriteString("})}\n")
	}
}
func (b *builder) incoming(pkg *packages.Package, skip skipped) {
	for _, name := range slices.Sorted(maps.Keys(cfg.ClientServices)) {
		origin := cfg.ClientServices[name]
		peer := origin == "peer"
		if !peer && origin != "server" {
			log.Fatalf("unknown caller for %s", name)
		}
		obj := pkg.Types.Scope().Lookup(name)
		if obj == nil || !obj.Exported() {
			log.Fatalf("missing client service %s", name)
		}
		iface, ok := obj.Type().Underlying().(*types.Interface)
		if !ok || iface.NumMethods() == 0 {
			log.Fatalf("%s: expected service interface", name)
		}
		if b.seen[name] {
			log.Fatalf("duplicate service %s", name)
		}
		b.seen[name] = true
		dir := FromServer
		if peer {
			dir = Peer
		}
		for i := 0; i < iface.NumMethods(); i++ {
			m := iface.Method(i)
			x := describe(name, m, skip, "Client")
			id := name + m.Name()
			fmt.Fprintf(&b.server, "// %sMethod is the RPC method name for %s.\n", id, x.key)
			fmt.Fprintf(&b.server, "const %sMethod=%q\n", id, x.key)
			if !peer && x.binding == "Bind" {
				fmt.Fprintf(&b.server, "// Broadcast%s enqueues q for client sessions that satisfy accept.\n// Delivery is asynchronous. Canceling ctx does not cancel queued deliveries.\n// The caller must not modify data referenced by q after the call.\n", id)
				fmt.Fprintf(&b.server, "func Broadcast%s(ctx context.Context,ss *rpc.Sessions,accept func(*rpc.Session)bool,q contracts.%s){ss.BroadcastContext(ctx,accept,%sMethod,q)}\n", id, x.q.Obj().Name(), id)
			}
			b.methods = append(b.methods, clientMethod{name, dir, x})
		}
	}
}
