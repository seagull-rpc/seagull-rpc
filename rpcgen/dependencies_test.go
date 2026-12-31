package rpcgen

import (
	"go/ast"
	"go/format"
	"go/importer"
	"go/parser"
	"go/token"
	"go/types"
	"strings"
	"testing"
)

func TestPrivateDependency(t *testing.T) {
	saved := cfg
	defer func() { cfg = saved }()
	cfg = config{Library: "example/lib", serviceImport: "example/service"}
	for _, tc := range []struct {
		method string
		ok     bool
	}{
		{"Read(context.Context,string)(int,bool,error); Reset(context.Context)error", true},
		{"Read(context.Context,string)int", false},
		{"Read(string)error", false},
		{"Read(context.Context,...int)error", false},
		{"read(context.Context)error", false},
	} {
		t.Run(tc.method, func(t *testing.T) {
			fset := token.NewFileSet()
			src := "package service;import \"context\";var _ context.Context;type Data interface{" + tc.method + "}"
			f, err := parser.ParseFile(fset, "service.go", src, 0)
			if err != nil {
				t.Fatal(err)
			}
			conf := types.Config{Importer: importer.Default()}
			pkg, err := conf.Check(cfg.serviceImport, fset, []*ast.File{f}, nil)
			if err != nil {
				t.Fatal(err)
			}
			b := builder{}
			tree := newAssembly(pkg, fset, "example")
			tree.adapters["Data"] = &boundary{iface: graphType(pkg.Scope().Lookup("Data").Type()), roots: []string{"Store"}}
			err = tree.adaptersFor(&b.server, newImports())
			if tc.ok != (err == nil) {
				t.Fatal(err)
			}
			if !tc.ok {
				return
			}
			out, err := format.Source(goFile("api", "Test", &b.server).Bytes())
			if err != nil {
				t.Fatal(err)
			}
			for _, want := range []string{"var _ service.Data = RemoteData{}", "out.R0, out.R1, err = local.Read(r, in.P1)", "return out.R0, out.R1, err", "err = local.Reset(r)", `"Store", "Dependency.Data.Read"`} {
				if !strings.Contains(string(out), want) {
					t.Fatal(want)
				}
			}
		})
	}
}
