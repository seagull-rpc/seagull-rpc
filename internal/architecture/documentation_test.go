package architecture_test

import (
	"go/ast"
	"go/doc"
	"go/parser"
	"go/token"
	"path/filepath"
	"strings"
	"testing"

	"golang.org/x/tools/go/packages"
)

// Check the same API surface a reader sees in GoDoc. Methods of private
// implementation types and programs under cmd are outside this contract.
func TestPublicGoDoc(t *testing.T) {
	pkgs, err := packages.Load(&packages.Config{
		Context: t.Context(),
		Dir:     "../..",
		Mode:    packages.NeedName | packages.NeedFiles,
	}, "./...")
	if err != nil {
		t.Fatal(err)
	}
	if len(pkgs) == 0 {
		t.Fatal("no packages found")
	}
	for _, p := range pkgs {
		if p.Name == "main" || len(p.GoFiles) == 0 || strings.Contains(p.PkgPath+"/", "/internal/") {
			continue
		}
		t.Run(p.PkgPath, func(t *testing.T) {
			if len(p.Errors) != 0 {
				t.Fatal(p.Errors)
			}
			fset := token.NewFileSet()
			var files []*ast.File
			for _, path := range p.GoFiles {
				f, err := parser.ParseFile(fset, path, nil, parser.ParseComments)
				if err != nil {
					t.Fatal(err)
				}
				checkValueDocs(t, f)
				files = append(files, f)
			}
			checkExamples(t, filepath.Dir(p.GoFiles[0]))
			api, err := doc.NewFromFiles(fset, files, p.PkgPath)
			if err != nil {
				t.Fatal(err)
			}
			if !strings.HasPrefix(api.Doc, "Package "+p.Name+" ") {
				t.Errorf("missing package overview for %s", p.Name)
			}
			check := func(functions []*doc.Func) {
				for _, f := range functions {
					if f.Doc == "" {
						t.Errorf("%s has no GoDoc", f.Name)
					}
				}
			}
			check(api.Funcs)
			for _, typ := range api.Types {
				if typ.Doc == "" {
					t.Errorf("%s has no GoDoc", typ.Name)
				}
				check(typ.Funcs)
				check(typ.Methods)
			}
		})
	}
}

// A block comment may document an entire group of related constants or errors.
func checkValueDocs(t *testing.T, f *ast.File) {
	t.Helper()
	for _, decl := range f.Decls {
		d, ok := decl.(*ast.GenDecl)
		if !ok || d.Doc.Text() != "" {
			continue
		}
		for _, s := range d.Specs {
			v, ok := s.(*ast.ValueSpec)
			if !ok || v.Doc.Text() != "" {
				continue
			}
			for _, n := range v.Names {
				if n.IsExported() {
					t.Errorf("%s has no GoDoc", n.Name)
				}
			}
		}
	}
}

// An example can pass go test yet still depend on a helper that readers
// cannot see. Ask go/doc to build the program it would show to a reader.
func checkExamples(t *testing.T, dir string) {
	t.Helper()
	paths, err := filepath.Glob(filepath.Join(dir, "*_test.go"))
	if err != nil {
		t.Fatal(err)
	}
	set := token.NewFileSet()
	for _, path := range paths {
		f, err := parser.ParseFile(set, path, nil, parser.ParseComments)
		if err != nil {
			t.Fatal(err)
		}
		for _, ex := range doc.Examples(f) {
			if ex.Play == nil {
				t.Errorf("%s: Example%s is not self-contained", path, ex.Name)
			}
			if ex.Output == "" && !ex.EmptyOutput {
				t.Errorf("%s: Example%s has no expected output", path, ex.Name)
			}
		}
	}
}
