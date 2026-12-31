package rpcgen

import (
	"bytes"
	"go/ast"
	"go/importer"
	"go/parser"
	"go/token"
	"go/types"
	"strings"
	"testing"
)

type fixtureImporter struct{ types.Importer }

func (i fixtureImporter) Import(path string) (*types.Package, error) {
	if path == "example" {
		pkg := types.NewPackage(path, "seagull")
		for _, name := range []string{"Telemetry", "Logger"} {
			obj := types.NewTypeName(token.NoPos, pkg, name, nil)
			types.NewNamed(obj, types.NewInterfaceType(nil, nil).Complete(), nil)
			pkg.Scope().Insert(obj)
		}
		pkg.MarkComplete()
		return pkg, nil
	}
	if path != "example/cluster/nodehost" {
		return i.Importer.Import(path)
	}
	pkg := types.NewPackage(path, "nodehost")
	for _, name := range []string{"ClientOptions", "ServerOptions"} {
		obj := types.NewTypeName(token.NoPos, pkg, name, nil)
		types.NewNamed(obj, types.NewStruct(nil, nil), nil)
		pkg.Scope().Insert(obj)
	}
	pkg.MarkComplete()
	return pkg, nil
}

func fixtureAssembly(t *testing.T, src string, roots ...string) (*assembly, error) {
	t.Helper()
	saved := cfg
	t.Cleanup(func() { cfg = saved })
	cfg = config{serviceImport: "example/rpc", Library: "example", moduleDir: "/tmp/fixture", Generated: "../generated", generatedImport: "example/generated", contractImport: "example/rpc"}
	fs := token.NewFileSet()
	file, err := parser.ParseFile(fs, "/tmp/fixture/internal/service/service.go", "package service\n"+src, 0)
	if err != nil {
		t.Fatal(err)
	}
	c := types.Config{Importer: fixtureImporter{importer.Default()}}
	pkg, err := c.Check(cfg.serviceImport, fs, []*ast.File{file}, nil)
	if err != nil {
		t.Fatal(err)
	}
	tree := newAssembly(pkg, fs, "example")
	if len(roots) > 0 {
		tree.nodes = map[string]nodeProfile{"chat": {Services: roots}}
	}
	return tree, tree.prepare()
}

// This synthetic package also defines the two types recognized by rpcCandidate.
// Integration tests use the real rpc and contracts packages.
const fixtureServices = `
 import "context"
 type Request struct{}
 type DTO struct{}
 type Chat struct{ hidden *Cache }
 type Other struct{}
 type Cache struct{ chat *Chat }
 func(*Chat)Run(Request,*DTO,*DTO)error{return nil}
 func(*Other)Run(Request,*DTO,*DTO)error{return nil}
 type Factory struct{a,b *Cache}
 func NewFactory(string)*Factory{return &Factory{}}
 func(f *Factory) Chat(context.Context)(*Chat,error){return &Chat{hidden:f.a},nil}
 func(f *Factory) Other(context.Context)(*Other,error){return &Other{},nil}
 func(f *Factory) Close()error{return nil}
 `

func TestApplicationCallsOnlyDeclaredFactories(t *testing.T) {
	tree, err := fixtureAssembly(t, fixtureServices+`
 func NewCache(path string,config bool)*Cache {panic("unrelated")}
 func NewChat(int)int{return 0}
 type Private struct{}
 func(*Private)Run(Request,*DTO,*DTO)error{return nil}
 `, "Chat", "Other")
	if err != nil {
		t.Fatal(err)
	}
	if len(tree.roots) != 2 || len(tree.adapters) != 0 || len(tree.warnings()) != 0 || !tree.closeFactory {
		t.Fatal("wrong RPC boundary")
	}
	files, err := tree.applicationFiles()
	if err != nil {
		t.Fatal(err)
	}
	code := string(files[len(files)-1].Data)
	if !strings.Contains(code, `"example/cluster/nodehost"`) || strings.Contains(code, `"example/channel/seagull`) {
		t.Fatal("generated application must depend on the nodehost contract without importing a Seagull channel")
	}
	for _, call := range []string{"factory.Chat(ctx)", "factory.Other(ctx)", "factory.Close()"} {
		if strings.Count(code, call) != 2 {
			t.Fatalf("server and worker must both call %s", call)
		}
	}
	for _, bad := range []string{"Private", "Cache", "NewChat(", "NewCache(", "path string", "Remote"} {
		if strings.Contains(code, bad) {
			t.Fatalf("generated code leaked %s", bad)
		}
	}
	data := string((&builder{tree: tree}).dependencyGraph().Data)
	if strings.Contains(data, "Cache") || !strings.Contains(data, "Factory.Chat") {
		t.Fatal(data)
	}
}

func TestNodeMainBindsOnlyDeclaredFactoryHooks(t *testing.T) {
	withHooks := strings.Replace(fixtureServices, `import "context"`, `import ("context"; "flag"; "crypto/ed25519")`, 1) + `
 func(*Factory) NodeFlags(*flag.FlagSet) {}
 func(*Factory) NodeServerKey()(ed25519.PublicKey,error){return nil,nil}
 `
	for _, tc := range []struct {
		src      string
		optional bool
	}{{fixtureServices, false}, {withHooks, true}} {
		tree, err := fixtureAssembly(t, tc.src, "Chat")
		if err != nil {
			t.Fatal(err)
		}
		var plan bytes.Buffer
		tree.nodePlan(&plan)
		main, err := nodeMain("chat", false)
		if err != nil {
			t.Fatal(err)
		}
		s := plan.String() + string(main.Data)
		for _, name := range []string{"NodeFlags", "NodeServerKey"} {
			if strings.Contains(s, "f."+name) != tc.optional {
				t.Fatalf("%s hooks = %t, got %s", name, tc.optional, s)
			}
		}
		if !strings.Contains(s, "f.Close") || !strings.Contains(s, "api.BuildNodeChat") || strings.Contains(s, "Other") {
			t.Fatalf("unexpected node composition: %s", s)
		}
	}
}

func TestNodeConnectionHooksHaveExactSignatures(t *testing.T) {
	base := strings.Replace(fixtureServices, `import "context"`, `import ("context"; "example/cluster/nodehost"; "net/http")`, 1)
	validClient := `func (*Factory) NodeClient(string, string) (nodehost.ClientOptions, error) { return nodehost.ClientOptions{}, nil }`
	validServer := `func (*Factory) NodeServer(*http.ServeMux) (nodehost.ServerOptions, error) { return nodehost.ServerOptions{}, nil }`
	for _, tc := range []struct {
		client, server string
		want           string
	}{
		{validClient, validServer, ""},
		{strings.Replace(validClient, "string, string", "string, int", 1), validServer, "NodeClient"},
		{strings.Replace(validClient, "string, string", "...string", 1), validServer, "NodeClient"},
		{strings.Replace(validClient, "nodehost.ClientOptions", "nodehost.ServerOptions", 2), validServer, "NodeClient"},
		{validClient, strings.Replace(validServer, "*http.ServeMux", "http.Handler", 1), "NodeServer"},
		{validClient, strings.Replace(validServer, "nodehost.ServerOptions", "nodehost.ClientOptions", 2), "NodeServer"},
	} {
		t.Run(tc.want+tc.client+tc.server, func(t *testing.T) {
			tree, err := fixtureAssembly(t, base+tc.client+"\n"+tc.server, "Chat")
			if tc.want == "" {
				if err != nil || !tree.nodeClient || !tree.nodeServer {
					t.Fatalf("valid hooks rejected: %v", err)
				}
				var plan bytes.Buffer
				tree.nodePlan(&plan)
				if !strings.Contains(plan.String(), "return f.NodeClient(base,profile)") || strings.Contains(plan.String(), "f.NodeServer") || strings.Contains(plan.String(), "Other") {
					t.Fatalf("node plan contains unexpected hooks: %s", plan.String())
				}
				files, err := tree.applicationFiles()
				if err != nil {
					t.Fatal(err)
				}
				app := string(files[len(files)-1].Data)
				for _, want := range []string{"nodeServer: factory.NodeServer", "configure = a.nodeServer", "nodehost.Serve"} {
					if !strings.Contains(app, want) {
						t.Fatalf("missing %s in application: %s", want, app)
					}
				}
			} else if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("expected %s signature error, got %v", tc.want, err)
			}
		})
	}
}

func TestFactoryInjectsNamedTelemetryAndLogger(t *testing.T) {
	base := strings.Replace(fixtureServices, `import "context"`, `import ("context"; seagull "example")`, 1)
	const old = `func(f *Factory) Chat(context.Context)(*Chat,error)`
	for _, tc := range []struct {
		name, params, want string
		fail               bool
	}{
		{"telemetry", `ctx context.Context, telemetry seagull.Telemetry`, `factory.Chat(ctx, seagull.ServiceTelemetry(ctx, "Chat"))`, false},
		{"logger", `ctx context.Context, logger seagull.Logger`, `factory.Chat(ctx, seagull.ServiceLogger(ctx, "Chat"))`, false},
		{"order", `ctx context.Context, logger seagull.Logger, telemetry seagull.Telemetry`, `factory.Chat(ctx, seagull.ServiceLogger(ctx, "Chat"), seagull.ServiceTelemetry(ctx, "Chat"))`, false},
		{"duplicate", `ctx context.Context, first seagull.Logger, second seagull.Logger`, "exactly once", true},
		{"blank", `ctx context.Context, _ seagull.Logger`, "must name", true},
		{"unnamed", `context.Context, seagull.Telemetry`, "must name", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			source := strings.Replace(base, old, `func(f *Factory) Chat(`+tc.params+`)(*Chat,error)`, 1)
			tree, err := fixtureAssembly(t, source, "Chat")
			if tc.fail {
				if err == nil || !strings.Contains(err.Error(), tc.want) {
					t.Fatalf("expected %q, got %v", tc.want, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			files, err := tree.applicationFiles()
			if err != nil {
				t.Fatal(err)
			}
			code := string(files[len(files)-1].Data)
			if strings.Count(code, tc.want) != 2 {
				t.Fatalf("expected constructor injection in server and node: %s", code)
			}
		})
	}
}

func TestStandaloneNodeRequiresApplicationInitializer(t *testing.T) {
	const valid = "func NewFactory(string)*Factory{return &Factory{}}"
	for _, decl := range []string{
		"", "func NewFactory()*Factory{return nil}",
		"func NewFactory(...string)*Factory{return nil}",
		"func NewFactory[T any](string)*Factory{return nil}",
		"func NewFactory(int)*Factory{return nil}",
		"func NewFactory(string)Factory{return Factory{}}",
		"func NewFactory(string)(*Factory,error){return nil,nil}",
		"var NewFactory = func(string)*Factory{return nil}",
	} {
		src := strings.Replace(fixtureServices, valid, decl, 1)
		if _, err := fixtureAssembly(t, src, "Chat"); err == nil || !strings.Contains(err.Error(), "func NewFactory(profile string) *Factory") {
			t.Errorf("%q: unexpected diagnostic %v", decl, err)
		}
		if _, err := fixtureAssembly(t, src); err != nil {
			t.Errorf("server-only application %q: %v", decl, err)
		}
	}
}

func TestRejectInvalidComposition(t *testing.T) {
	const base = `import "context";var _ context.Context; type Chat struct{}; type Other struct{}; type Factory struct{}; `
	for _, tc := range []struct{ src, want string }{
		{"type Chat struct{}", "declare type Factory"},
		{"type Factory[T any] struct{}", "non-generic"},
		{"type Factory interface{}", "must be a struct"},
		{"type Real struct{}; type Factory = Real", "non-generic"},
		{base, "missing service.Factory.Chat"},
		{base + "func(Factory)Chat(context.Context)(*Chat,error){return nil,nil}", "pointer receiver"},
		{base + "func(*Factory)Chat()(*Chat,error){return nil,nil}", "context.Context"},
		{base + "func(*Factory)Chat(context.Context,string)(*Chat,error){return nil,nil}", "inside the factory"},
		{base + "func(*Factory)Chat(context.Context)(*Chat,bool){return nil,false}", "return (*Chat, error)"},
		{base + "func(*Factory)Chat(context.Context)(Chat,error){return Chat{},nil}", "pointer"},
		{base + "func(*Factory)Chat(context.Context)(*Other,error){return nil,nil}", "must return (*Chat, error)"},
		{base + "func(*Factory)Chat(context.Context)(*Chat,error){return nil,nil}", "has no RPC methods"},
		{base + "func(*Factory)Close(){}", "func() error"},
		{base + "func(*Factory)NodeFlags(){}", "func(*flag.FlagSet)"},
		{base + "func(*Factory)NodeServerKey(){}", "ed25519.PublicKey"},
		{base + "func(Factory)Close()error{return nil}", "pointer receiver"},
	} {
		_, err := fixtureAssembly(t, tc.src, "Chat")
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("for %s got %v, want %s", tc.src, err, tc.want)
		}
	}
}
