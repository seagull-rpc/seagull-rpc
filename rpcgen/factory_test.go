package rpcgen

import (
	"go/types"
	"strings"
	"testing"
)

func TestFactoryKeepsApplicationChoicesPrivate(t *testing.T) {
	const program = `
	import ("context"; "io"; "strings")
	type Factory struct { shared io.Reader }
	type Chat struct { left, right io.Reader; shared io.Reader }
	type Other struct { shared io.Reader }
	func(*Factory) unrelated(_ int){}
	func NewReader()int{return 1}
	func ProvideReader()string{return "irrelevant"}
	func NewChat(bool)(*Chat,int){return nil,1}
	func(f *Factory) Chat(context.Context)(*Chat,error){
		return &Chat{strings.NewReader("a"),strings.NewReader("b"),f.shared},nil
	}
	func(f *Factory) Other(context.Context)(*Other,error){return &Other{f.shared},nil}
	`
	tree, err := fixtureAssembly(t, program)
	if err != nil {
		t.Fatal(err)
	}
	files, err := tree.applicationFiles()
	if err != nil {
		t.Fatal(err)
	}
	code := string(files[len(files)-1].Data)
	for _, hidden := range []string{"Reader", "shared", "NewChat", "unrelated", "Provide", "factory.Close"} {
		if strings.Contains(code, hidden) {
			t.Errorf("private application detail %s in generated code", hidden)
		}
	}
}

func TestFactoryCallbackValidation(t *testing.T) {
	const base = `import "context"
	type ServerOnly struct{}
	type Factory struct{}
	type Owner struct{ServerOnly}
	func(*Owner)Read(context.Context)error{return nil}
	type Chat struct{}
	type Store interface{Read(context.Context)error}
	`
	const owner = `func(*Factory)Store(context.Context)(*Owner,error){return nil,nil}
	`
	for _, tc := range []struct{ extra, want string }{
		{owner, "no service consumer"},
		{owner + `func(*Factory)Chat(context.Context,Store,Store)(*Chat,error){return nil,nil}`, "duplicate server callback"},
		{`func(*Factory)Chat(context.Context,Store)(*Chat,error){return nil,nil}`, "only explicitly declared"},
		{`func(*Factory)Store(context.Context)(*Chat,error){return nil,nil}`, "rpc.ServerOnly"},
		{`func(*Factory)Store(context.Context)(Store,error){return nil,nil}`, "pointer"},
		{`type Empty interface{};func(*Factory)Empty(context.Context)(*Owner,error){return nil,nil}`, "server callback"},
		{`type Generic[T any] interface{Read(context.Context,T)error};func(*Factory)Generic(context.Context)(*Owner,error){return nil,nil}`, "server callback"},
		{`type UnusedParam[T any] interface{Read(context.Context)error};func(*Factory)UnusedParam(context.Context)(*Owner,error){return nil,nil}`, "server callback"},
	} {
		_, err := fixtureAssembly(t, base+tc.extra)
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("got %v for %s, want %s", err, tc.extra, tc.want)
		}
	}
}

func TestCompositionAliasesDoNotShadowImports(t *testing.T) {
	saved := cfg
	defer func() { cfg = saved }()
	cfg.serviceImport = "example.org/internal/service"
	cfg.contractImport = "example.org/contracts"
	cfg.Library = "github.com/v-grabko1999/seagull-rpc"
	imp := newImports()
	for _, name := range []string{"sync", "context", "errors", "service", "factory", "http"} {
		pkg := types.NewPackage("example.org/modules/"+name, name)
		if got := imp.qual(pkg); got != name+"2" || imp.qual(pkg) != got {
			t.Errorf("alias for %s = %s", name, got)
		}
	}
	if imp.qual(types.NewPackage("sync", "sync")) != "sync" {
		t.Error("renamed standard sync package")
	}
}
