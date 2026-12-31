package rpcgen

import (
	"go/ast"
	"go/format"
	"go/parser"
	"go/token"
	"go/types"
	"strings"
	"testing"
)

func TestGeneratedClientDoc(t *testing.T) {
	old := cfg
	defer func() { cfg = old }()
	cfg = config{Library: "example.org/rpc", contractImport: "example.org/app/contracts"}
	dto := types.NewNamed(types.NewTypeName(token.NoPos, nil, "Note", nil), types.NewStruct(nil, nil), nil)
	method := func(key string, stream Stream) Method {
		_, name, _ := strings.Cut(key, ".")
		return Method{Name: name, Key: key, Stream: stream, Request: dto, Response: dto}
	}
	client := Client{Name: "desktop", Services: []Service{
		{Name: "Notes", Methods: []Method{method("Notes.Find", Unary), method("Notes.FindContext", Unary), method("Notes.Export", Duplex)}},
		{Name: "Inbox", Direction: FromServer, Methods: []Method{method("Inbox.Receive", Unary)}},
		{Name: "Direct", Direction: Peer, Methods: []Method{method("Direct.Post", Unary), method("Direct.Send", Input)}},
	}}
	files, err := (goLanguage{}).Generate(client, Runtime{})
	if err != nil {
		t.Fatal(err)
	}
	data, err := format.Source(files[0].Data)
	if err != nil {
		t.Fatal(err)
	}
	f, err := parser.ParseFile(token.NewFileSet(), files[0].Path, data, parser.ParseComments)
	if err != nil {
		t.Fatal(err)
	}
	if !ast.IsGenerated(f) || !strings.HasPrefix(f.Doc.Text(), "Package client ") {
		t.Fatalf("generated marker or package documentation missing: %s", f.Doc.Text())
	}
	for _, decl := range f.Decls {
		switch d := decl.(type) {
		case *ast.GenDecl:
			if d.Tok != token.IMPORT && d.Doc == nil {
				t.Errorf("undocumented %s declaration", d.Tok)
			}
		case *ast.FuncDecl:
			if !strings.HasPrefix(d.Doc.Text(), d.Name.Name+" ") {
				t.Errorf("%s has no leading documentation", d.Name)
			}
			if d.Name.Name == "Find" && !strings.Contains(d.Doc.Text(), "[NotesClient.FindContext_]") {
				t.Errorf("wrong link to disambiguated method: %s", d.Doc.Text())
			}
		}
	}
}
