package integration

import (
	"fmt"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

func compositionFixture(t *testing.T) string {
	t.Helper()
	_, file, _, _ := runtime.Caller(0)
	framework, err := filepath.Abs(filepath.Join(filepath.Dir(file), "../.."))
	if err != nil {
		t.Fatal(err)
	}
	dst := t.TempDir()
	src := filepath.Join(filepath.Dir(file), "testdata/app")
	if err := filepath.WalkDir(src, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(src, path)
		if err != nil {
			return err
		}
		target := filepath.Join(dst, rel)
		if d.IsDir() {
			return os.MkdirAll(target, 0755)
		}
		b, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		return os.WriteFile(target, b, 0644)
	}); err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(filepath.Join(dst, "go.mod"), os.O_APPEND|os.O_WRONLY, 0644)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fmt.Fprintf(f, "\nreplace github.com/v-grabko1999/seagull-rpc => %s\n", filepath.ToSlash(framework)); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	sums, err := os.ReadFile(filepath.Join(framework, "go.sum"))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dst, "go.sum"), sums, 0644); err != nil {
		t.Fatal(err)
	}
	return dst
}
func fixtureCommand(dir string, args ...string) (string, error) {
	cmd := exec.Command("go", args...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "GOFLAGS=-mod=mod", "GOWORK=off")
	out, err := cmd.CombinedOutput()
	return string(out), err
}
func writeFixture(t *testing.T, root, name, content string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(root, name), []byte(content), 0644); err != nil {
		t.Fatal(err)
	}
}

// Keys are relative to the fixture module, including generated/ or cmd/nodes/.
type snapshot map[string]string

func (s snapshot) require(t *testing.T, path string) string {
	t.Helper()
	value, ok := s[path]
	if !ok {
		t.Fatalf("missing generated file %s", path)
	}
	return value
}

func generatedSnapshot(t *testing.T, root string) snapshot {
	t.Helper()
	result := snapshot{}
	for _, sub := range []string{"generated", "cmd/nodes"} {
		base := filepath.Join(root, sub)
		if err := filepath.WalkDir(base, func(path string, d os.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if d.IsDir() {
				return nil
			}
			data, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			rel, err := filepath.Rel(root, path)
			if err != nil {
				return err
			}
			result[filepath.ToSlash(rel)] = string(data)
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	return result
}

func TestGeneratedCompositionCases(t *testing.T) {
	if testing.Short() {
		t.Skip("generates and compiles isolated fixture")
	}
	dir := compositionFixture(t)
	if out, err := fixtureCommand(dir, "get", "github.com/v-grabko1999/seagull-rpc/rpcgen@v0.0.0"); err != nil {
		t.Fatalf("prepare module: %v\n%s", err, out)
	}
	raw, err := os.ReadFile(filepath.Join(dir, "service/factory.go"))
	if err != nil {
		t.Fatal(err)
	}
	base := string(raw)
	generate := func() (string, error) { return fixtureCommand(dir, "tool", "rpcgen", "-config", "seagull/rpcgen.json") }
	// Local implementation details are deliberately opaque. These names,
	// cycles, and choices of implementation cannot affect factory wiring.
	private := `package service
import "context"
type OtherRoom struct{}
func (*OtherRoom) Increment(context.Context)(int,error){return 0,nil}
type Loop struct{Next *Loop}
func ProvideRoom() Room {panic("unrelated")}
func OpenNode(string)int{return 0}
func NewLoop(x *Loop)bool{return x!=nil}
`
	writeFixture(t, dir, "service/private.go", private)
	out, err := generate()
	if err != nil {
		t.Fatalf("generate: %v\\n%s", err, out)
	}
	if !strings.Contains(out, "Path: Chat → Room") || strings.Contains(out, "Middle") {
		t.Fatalf("incorrect callback diagnostics: %s", out)
	}
	before := generatedSnapshot(t, dir)
	again, err := generate()
	if err != nil || out != again || !maps.Equal(before, generatedSnapshot(t, dir)) {
		t.Fatalf("not reproducible: %v %s", err, again)
	}
	if out, err = fixtureCommand(dir, "test", "./generated/...", "./cmd/nodes/..."); err != nil {
		t.Fatalf("compile: %v %s", err, out)
	}
	application := before.require(t, "generated/server/application_gen.go")
	for _, name := range []string{"Loop", "OpenNode", "ProvideRoom", "NewChat", "NewMiddle", "OtherRoom"} {
		if strings.Contains(application, name) {
			t.Fatal("internal constructor leaked:", name)
		}
	}
	for _, tc := range []struct{ name, src, want string }{
		{"server only root", base + `
type Root struct{ChatNode;rpc.ServerOnly}
func (*Factory)Root(context.Context)(*Root,error){return nil,nil}
`, "embeds rpc.ServerOnly"},
		{"unmarked owner", strings.Replace(base, "rpc.ServerOnly", "_ rpc.Request", 1), "embedding rpc.ServerOnly"},
		{"invalid constructor", strings.Replace(base, "(*Chat, error)", "(*Chat, any)", 1), "return (*Chat, error)"},
		{"interface return", strings.Replace(base, "(*Owner, error)", "(Room, error)", 1), "must return a pointer"},
		{"service and adapter conflict", base + `
type ServerOnlyRoom struct{}
func (*Factory)ServerOnlyRoom(context.Context)(*ServerOnlyRoom,error){return nil,nil}
`, "generated name conflict: BindServerOnlyRoom"},
		{"implicit dependency", strings.Replace(base, "Chat(ctx context.Context, r Room)", "Chat(ctx context.Context, r *Owner)", 1), "inside the factory"},
		{"missing factory", strings.Replace(base, "func (f *Factory) Chat(", "func (f *Factory) chat(", 1), "missing service.Factory.Chat"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			writeFixture(t, dir, "service/factory.go", tc.src)
			out, err := generate()
			if err == nil || !strings.Contains(out, tc.want) {
				t.Fatalf("wanted %q error, got %v:\\n%s", tc.want, err, out)
			}
			if !maps.Equal(before, generatedSnapshot(t, dir)) {
				t.Fatal("invalid factory overwrote generated code")
			}
		})
	}
}

func TestGeneratedFileOwnership(t *testing.T) {
	if testing.Short() {
		t.Skip("runs the project generator")
	}
	dir := compositionFixture(t)
	if out, err := fixtureCommand(dir, "get", "github.com/v-grabko1999/seagull-rpc/rpcgen@v0.0.0"); err != nil {
		t.Fatalf("prepare module: %v\n%s", err, out)
	}
	generate := func() (string, error) {
		return fixtureCommand(dir, "tool", "rpcgen", "-config", "seagull/rpcgen.json")
	}
	if out, err := generate(); err != nil {
		t.Fatalf("generate: %v\n%s", err, out)
	}
	original := generatedSnapshot(t, dir)
	for _, file := range []string{"generated/server/services_gen.go", "generated/dependencies.json", "cmd/nodes/chat/main.go"} {
		t.Run(file, func(t *testing.T) {
			body := original.require(t, file)
			writeFixture(t, dir, file, body+"\n// user change\n")
			before := generatedSnapshot(t, dir)
			out, err := generate()
			if err == nil || !strings.Contains(filepath.ToSlash(out), file) {
				t.Fatalf("expected conflict for %s: %v\n%s", file, err, out)
			}
			if after := generatedSnapshot(t, dir); !maps.Equal(before, after) {
				t.Fatal("changed files during rejected generation")
			}
			writeFixture(t, dir, file, body)
		})
	}
	// A removed profile can leave user files in its directory. Only the
	// pristine entrypoint is ours, never an edited copy or a neighbour.
	writeFixture(t, dir, "cmd/nodes/chat/README.md", "my notes")
	modified := original.require(t, "cmd/nodes/auth/main.go") + "\n// keep\n"
	writeFixture(t, dir, "cmd/nodes/auth/main.go", modified)
	writeFixture(t, dir, "service/nodes.go", "package service\n")
	if out, err := generate(); err != nil {
		t.Fatalf("remove profiles: %v\n%s", err, out)
	}
	after := generatedSnapshot(t, dir)
	if _, present := after["cmd/nodes/chat/main.go"]; present || after["cmd/nodes/chat/README.md"] != "my notes" ||
		after["cmd/nodes/auth/main.go"] != modified {
		t.Fatal("stale cleanup failed to distinguish user files")
	}
}

func TestPrivateComponentAndPublicMethods(t *testing.T) {
	if testing.Short() {
		t.Skip("generates an isolated fixture")
	}
	dir := compositionFixture(t)
	if out, err := fixtureCommand(dir, "get", "github.com/v-grabko1999/seagull-rpc/rpcgen@v0.0.0"); err != nil {
		t.Fatalf("prepare module: %v\n%s", err, out)
	}
	const implementation = `package service
import (
 "context"
 "fixture/contracts"
 "github.com/v-grabko1999/seagull-rpc/rpc"
)

type Secret struct{ rpc.ServerOnly }
func (*Secret) Delete(_ rpc.Request, _ *contracts.Request, out *contracts.Response) error { out.Room=42;return nil }
type Host struct{ Secret *Secret }
func(*Factory)Host(context.Context)(*Host,error){return &Host{Secret:&Secret{}},nil}
func (h *Host) Query(r rpc.Request,q *contracts.Request,out *contracts.Response)error{return h.Secret.Delete(r,q,out)}
`
	nodes, err := os.ReadFile(filepath.Join(dir, "service/nodes.go"))
	if err != nil {
		t.Fatal(err)
	}
	for _, withProfiles := range []bool{false, true} {
		declarations := "package service\n"
		if withProfiles {
			declarations = string(nodes)
		}
		writeFixture(t, dir, "service/nodes.go", declarations)
		for _, explicit := range []bool{false, true} {
			source := implementation
			if explicit {
				source += `func(*Factory)Secret(context.Context)(*Secret,error){return &Secret{},nil}`
			}
			writeFixture(t, dir, "service/host.go", source)
			if out, err := fixtureCommand(dir, "tool", "rpcgen", "-config", "seagull/rpcgen.json"); err != nil {
				t.Fatalf("generate: %v\n%s", err, out)
			}
			for _, file := range []string{"services_gen.go", "application_gen.go"} {
				raw, err := os.ReadFile(filepath.Join(dir, "generated", "server", file))
				if err != nil {
					t.Fatal(err)
				}
				code := string(raw)
				if !strings.Contains(code, "BindHost(") || strings.Contains(code, "BindSecret(") != explicit {
					t.Fatalf("public RPC registration in %s profiles=%v explicit=%v:\n%s", file, withProfiles, explicit, code)
				}
			}
		}
	}
}

func TestGeneratedResourceLifecycle(t *testing.T) {
	if testing.Short() {
		t.Skip("generates and executes isolated fixture")
	}
	dir := compositionFixture(t)
	if out, err := fixtureCommand(dir, "get", "github.com/v-grabko1999/seagull-rpc/rpcgen@v0.0.0"); err != nil {
		t.Fatalf("prepare module: %v\n%s", err, out)
	}
	readFile := func(name string) string {
		t.Helper()
		b, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			t.Fatal(err)
		}
		return string(b)
	}
	local := strings.Replace(readFile("local/state.go"), `return &State{values: map[string]int{}}`, `s:=&State{values:map[string]int{}}; Last=s; return s`, 1) + `
var Last *State
var Events []string
var Fail bool
func Record(s string) { Events = append(Events,s) }
func (*State) Close() error { Record("state"); return nil }
`
	room := strings.Replace(readFile("room/room.go"), `"context"`, `"context"
 "fixture/local"`, 1) + `
func (*Room) Close() error { local.Record("room"); return nil }
`
	service := readFile("service/services.go") + `
func (*Middle) Close() error { local.Record("middle"); return nil }
func (*Chat) Ready() bool { return true }
func (*Audit) Close() error { local.Record("audit"); return nil }
func (*Middle) Format(rpc.Request, string, string) error { return nil }
`
	// The developer chooses the order, which resources to share, and how
	// to roll back an incomplete construction. Only Factory.Close is special.
	factory := `package service
import (
 "context"
 "errors"
 "fixture/local"
 "fixture/room"
 "github.com/v-grabko1999/seagull-rpc/rpc"
)
type Owner struct {rpc.ServerOnly; *room.Room}
type Factory struct{
    auth *Auth
    middle *Middle
    state *local.State
    close []func()error
}
func NewFactory(string)*Factory{return &Factory{}}
func (f *Factory)Room(context.Context)(*Owner,error){
    x:=room.NewRoom()
    f.close=append(f.close,x.Close)
    return &Owner{Room:x},nil
}
func (f *Factory)Auth(context.Context)(*Auth,error){
    if f.auth==nil {f.auth=NewAuth()}
    return f.auth,nil
}
func(f *Factory)prepare(ctx context.Context,r Room){
    if f.middle!=nil{return}
    a,_:=f.Auth(ctx)
    f.middle=NewMiddle(r,a)
    f.state=local.NewState()
    f.close=append(f.close,f.middle.Close,f.state.Close)
}
func(f *Factory)Audit(ctx context.Context,r Room)(*Audit,error){
    f.prepare(ctx,r)
    a:=NewAudit(f.middle,f.state)
    f.close=append(f.close,a.Close)
    return a,nil
}
func(f *Factory)Chat(ctx context.Context,r Room)(*Chat,error){
    f.prepare(ctx,r)
    f.close=append(f.close,func()error{local.Record("chat");if local.Fail{return errors.New("close error")};return nil})
    if local.Fail{return nil,errors.New("constructor failed")}
    return NewChat(f.middle,f.state),nil
}
func(f *Factory)Close()error{
    var err error
    for i:=len(f.close)-1;i>=0;i--{err=errors.Join(err,f.close[i]())}
    return err
}
`
	writeFixture(t, dir, "service/factory.go", factory)
	writeFixture(t, dir, "local/state.go", local)
	writeFixture(t, dir, "room/room.go", room)
	writeFixture(t, dir, "service/services.go", service)
	const testSource = `package runtimecheck
import (
 "reflect"
 "strings"
 "fixture/service"
 "testing"
 "os"
 "os/exec"
 api "fixture/generated/server"
 "fixture/local"
 "fixture/room"
)
func TestCompositionLifecycle(t *testing.T) {
 local.Events=nil; local.Fail=false; local.Created.Store(0); room.Created.Store(0)
 app,err:=api.NewApplication(t.Context(),&service.Factory{}); if err!=nil {t.Fatal(err)}
 if local.Created.Load()!=1 || room.Created.Load()!=1 {t.Fatalf("shared objects state=%d room=%d",local.Created.Load(),room.Created.Load())}
 if err:=app.Close();err!=nil {t.Fatal(err)}
 if err:=app.Close();err!=nil {t.Fatal(err)}
 if want:=[]string{"chat","audit","state","middle","room"};!reflect.DeepEqual(local.Events,want){t.Fatalf("close=%v want %v",local.Events,want)}
 local.Events=nil; local.Fail=true; local.Created.Store(0); room.Created.Store(0)
 app,err=api.NewApplication(t.Context(),&service.Factory{}); if err==nil || app!=nil {t.Fatalf("constructor failure: app=%v err=%v",app,err)}
 if !strings.Contains(err.Error(),"constructor failed") || !strings.Contains(err.Error(),"close error"){t.Fatal("lost error",err)}
 if local.Created.Load()!=1 || room.Created.Load()!=1 {t.Fatalf("failed initialization created duplicate objects")}
 if want:=[]string{"chat","audit","state","middle","room"};!reflect.DeepEqual(local.Events,want){t.Fatalf("failure cleanup=%v want %v",local.Events,want)}
 local.Events=nil; local.Fail=false; local.Created.Store(0); room.Created.Store(0)
 _,closeNode,err:=api.BuildNodeChat(t.Context(),&service.Factory{}); if err!=nil {t.Fatal(err)}
 if local.Created.Load()!=1 || room.Created.Load()!=0 {t.Fatalf("node objects state=%d room=%d",local.Created.Load(),room.Created.Load())}
 if err:=closeNode();err!=nil {t.Fatal(err)}
 if err:=closeNode();err!=nil {t.Fatal(err)}
 if want:=[]string{"chat","audit","state","middle"};!reflect.DeepEqual(local.Events,want){t.Fatalf("node close=%v want %v",local.Events,want)}
 local.Events=nil; local.Fail=true
 if services,release,err:=api.BuildNodeChat(t.Context(),&service.Factory{});err==nil||release!=nil||services!=nil {t.Fatal("partially constructed node escaped")}
 if want:=[]string{"chat","audit","state","middle"};!reflect.DeepEqual(local.Events,want){t.Fatalf("node failure cleanup=%v want %v",local.Events,want)}
}
func TestNodeProcessIsolation(t *testing.T) {
 if os.Getenv("SEAGULL_NODE_ISOLATION_CHILD")=="1" {
  _,closeNode,err:=api.BuildNodeChat(t.Context(),&service.Factory{}); if err!=nil {t.Fatal(err)}; defer closeNode()
  if local.Last==nil || local.Last.Increment()!=1 || local.Last.Increment()!=2 {t.Fatal("unexpected local state")}; return
 }
 exe,err:=os.Executable(); if err!=nil {t.Fatal(err)}
 children:=make([]*exec.Cmd,2)
 for i:=range children { children[i]=exec.Command(exe,"-test.run=^TestNodeProcessIsolation$"); children[i].Env=append(os.Environ(),"SEAGULL_NODE_ISOLATION_CHILD=1"); if err=children[i].Start();err!=nil {t.Fatal(err)} }
 for _,child:=range children {if err=child.Wait();err!=nil {t.Fatalf("node process: %v",err)}}
}
`
	writeFixture(t, dir, "runtimecheck/lifecycle_test.go", testSource)
	if out, err := fixtureCommand(dir, "tool", "rpcgen", "-config", "seagull/rpcgen.json"); err != nil {
		t.Fatalf("generate: %v\n%s", err, out)
	}
	if out, err := fixtureCommand(dir, "test", "./runtimecheck", "-run", "^Test(CompositionLifecycle|NodeProcessIsolation)$", "-count=1"); err != nil {
		t.Fatalf("lifecycle: %v\n%s", err, out)
	}
}

func TestTelemetryAndLoggerWithCallback(t *testing.T) {
	if testing.Short() {
		t.Skip("generates a separate consumer module")
	}
	dir := compositionFixture(t)
	if out, err := fixtureCommand(dir, "get", "github.com/v-grabko1999/seagull-rpc/rpcgen@v0.0.0"); err != nil {
		t.Fatalf("prepare: %v: %s", err, out)
	}
	path := filepath.Join(dir, "service/factory.go")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	source := strings.Replace(string(raw), `"context"`, `"context"`+"\n"+`seagull "github.com/v-grabko1999/seagull-rpc"`, 1)
	source = strings.Replace(source, `Room(context.Context)`, `Room(ctx context.Context, logger seagull.Logger)`, 1)
	source = strings.Replace(source, `Chat(ctx context.Context, r Room)`, `Chat(ctx context.Context, telemetry seagull.Telemetry, r Room, logger seagull.Logger)`, 1)
	if source == string(raw) {
		t.Fatal("fixture signatures not found")
	}
	writeFixture(t, dir, "service/factory.go", source)
	if out, err := fixtureCommand(dir, "tool", "rpcgen", "-config", "seagull/rpcgen.json"); err != nil {
		t.Fatalf("generate: %v: %s", err, out)
	}
	app := generatedSnapshot(t, dir).require(t, "generated/server/application_gen.go")
	for _, want := range []string{
		`factory.Room(ctx, seagull.ServiceLogger(ctx, "Room"))`,
		`factory.Chat(ctx, seagull.ServiceTelemetry(ctx, "Chat"), instanceRoom, seagull.ServiceLogger(ctx, "Chat"))`,
		`factory.Chat(ctx, seagull.ServiceTelemetry(ctx, "Chat"), RemoteRoom{}, seagull.ServiceLogger(ctx, "Chat"))`,
	} {
		if !strings.Contains(app, want) {
			t.Errorf("missing call %s", want)
		}
	}
	if out, err := fixtureCommand(dir, "test", "-race", "./runtimecheck", "./cmd/nodes/..."); err != nil {
		t.Fatalf("runtime: %v: %s", err, out)
	}
}
