package rpcgen

import (
	"bytes"
	"go/ast"
	"go/parser"
	"go/token"
	"go/types"
	"strings"
	"testing"

	"golang.org/x/tools/go/packages"
)

func TestPlansAndRoutes(t *testing.T) {
	const src = `package example
 type Public struct{}
 type Protected struct{}
 type Open struct{Public}
 type Guard struct{Protected; state string}
 func(g *Guard) Middleware()error {g.state="checked";return nil}
 type Reader struct{Guard}
 type Moderator struct{Guard}
 type Both struct{Reader; Moderator; Text}
 type Conflict struct{Open;Reader}
 type Unchecked struct{Protected}
 type Restricted struct{Protected ` + "`roles:\"reader,admin\"`" + `}
 type AlsoRestricted struct{Protected ` + "`roles:\"owner\"`" + `}
 type Nested struct{Restricted;Text}
 type TwoSets struct{Restricted;AlsoRestricted}
 type DuplicateRole struct{Protected ` + "`roles:\"reader,reader\"`" + `}
 type InvalidName struct{Protected ` + "`roles:\"*\"`" + `}
 type TagOnPublic struct{Public ` + "`roles:\"admin\"`" + `}
 type A struct{Text}
 type B struct{Text}
 type Duplicate struct{A; B}
 type Empty struct{}
 type Stub struct{}
 func(Stub) Validate()(bool,string){return true, ""}
 func(Stub) ClientMiddleware()error{return nil}
 type OnlyServer struct{Stub; Protected}
 func(OnlyServer) ServerMiddleware() error {panic("server")}
 type Auth struct{Name string}
 func(a *Auth) Middleware()error{a.Name="local";return nil}
 type Member struct{Auth}
 func(m *Member) ServerMiddleware()error{m.Name="server";return nil}
 type Text struct{Body string}
 func(t *Text) Prepare(){t.Body+="."}
 func(t Text) Validate()(ok bool, msg string){return t.Body!="","empty"}
 func(t *Text) ClientMiddleware()error{t.Body+="!";return nil}
 type Post struct{Member;Stub;Text}
 func(p *Post) Validate()(bool,string){return len(p.Body)>0,"invalid"}
 `
	fs := token.NewFileSet()
	f, err := parser.ParseFile(fs, "example.go", src, 0)
	if err != nil {
		t.Fatal(err)
	}
	info := &types.Info{Defs: map[*ast.Ident]types.Object{}, Uses: map[*ast.Ident]types.Object{}, Types: map[ast.Expr]types.TypeAndValue{}}
	pkg, err := new(types.Config).Check("example", fs, []*ast.File{f}, info)
	if err != nil {
		t.Fatal(err)
	}
	skip := stubs([]*packages.Package{{Syntax: []*ast.File{f}, TypesInfo: info}})
	plan := func(n, side string) []step { return skip.plan(pkg.Scope().Lookup(n).Type().(*types.Named), side) }
	for _, name := range []string{"Empty", "Stub", "OnlyServer"} {
		p := plan(name, "Client")
		if len(p) != 0 || Virtual.route("Chat.Ping", p) != "Chat.Ping" {
			t.Fatalf("unexpected route for %s", name)
		}
	}
	named := func(name string) *types.Named { return pkg.Scope().Lookup(name).Type().(*types.Named) }
	for _, n := range []string{"Open", "Both", "OnlyServer"} {
		if _, err := skip.access(named(n), "example", "Server"); err != nil {
			t.Fatal(err)
		}
	}
	for _, name := range []string{"Restricted", "Nested"} {
		roles, err := skip.access(named(name), "example", "Server")
		if err != nil || strings.Join(roles, ",") != "reader,admin" {
			t.Fatal(name, roles, err)
		}
		if _, err := skip.access(named(name), "example", "Client"); err == nil {
			t.Fatal("roles on client", name)
		}
	}
	for _, n := range []string{"Conflict", "Unchecked", "Empty", "TwoSets", "DuplicateRole", "InvalidName", "TagOnPublic"} {
		if _, err := skip.access(named(n), "example", "Server"); err == nil {
			t.Fatal(n)
		}
	}
	if _, err := skip.access(named("OnlyServer"), "example", "Client"); err == nil {
		t.Fatal("client accepted server-only guard")
	}
	if _, err := skip.buildPlan(named("Duplicate"), "Server"); err == nil || !strings.Contains(err.Error(), "q.A.Text") || !strings.Contains(err.Error(), "q.B.Text") {
		t.Fatal(err)
	}
	for _, side := range []string{"Client", "Server"} {
		var b bytes.Buffer
		emit(&b, plan("Both", side))
		if strings.Count(b.String(), ".Guard.Middleware(") != 1 || !strings.Contains(b.String(), "q.Moderator.Guard = q.Reader.Guard") {
			t.Fatal(b.String())
		}
	}
	client := plan("Post", "Client")
	if Virtual.route("Chat.Send", client) != "VirtualChat.Send" || Local.route("Chat.Send", client) != "Chat.Send" {
		t.Fatal("route")
	}
	names := func(steps []step) string {
		var out []string
		for _, s := range steps {
			out = append(out, s.path+"."+s.method.Name())
		}
		return strings.Join(out, ",")
	}
	prefix := "q.Text.Prepare,q.Text.Validate,q.Validate,q.Member.Auth.Middleware,"
	if got := names(client); got != prefix+"q.Text.ClientMiddleware" {
		t.Error(got)
	}
	if got := names(plan("Post", "Server")); got != prefix+"q.Member.ServerMiddleware" {
		t.Error(got)
	}
}
