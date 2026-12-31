package integration

import (
	"encoding/json"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// Exercise the real package loader rather than matching source strings or
// trusting a naming convention. No declaration executes while generating.
func TestNewNodeDeclarations(t *testing.T) {
	if testing.Short() {
		t.Skip("generates a separate consumer module")
	}
	dir := compositionFixture(t)
	if out, err := fixtureCommand(dir, "get", "github.com/v-grabko1999/seagull-rpc/rpcgen@v0.0.0"); err != nil {
		t.Fatalf("%v: %s", err, out)
	}
	generate := func(code string) (string, error) {
		writeFixture(t, dir, "service/nodes.go", "package service\n"+code+"\n")
		return fixtureCommand(dir, "tool", "rpcgen", "-config", "seagull/rpcgen.json")
	}
	// An alias denotes the same Go type. A named field and a promoted
	// embedding are not declarations.
	const positive = `
 import . "github.com/v-grabko1999/seagull-rpc/rpc"
 type Alias = ChatNode
 type Plain struct{ Named ChatNode }
 type Indirect struct{ *Chat }
 const prefix = "chat-"
 var _ = NewNode[Alias](prefix+"audit")
 func init(){panic("generation ran the application")}
 `
	out, err := generate(positive)
	if err != nil {
		t.Fatalf("aliases: %v: %s", err, out)
	}
	files := generatedSnapshot(t, dir)
	const entrypoint = "cmd/nodes/chat-audit/main.go"
	files.require(t, entrypoint)
	dependencies := files.require(t, "generated/dependencies.json")
	var plan struct {
		Nodes []struct {
			Name     string
			Services []string
		}
	}
	if err := json.Unmarshal([]byte(dependencies), &plan); err != nil {
		t.Fatal(err)
	}
	if len(plan.Nodes) != 1 || plan.Nodes[0].Name != "chat-audit" || !slices.Equal(plan.Nodes[0].Services, []string{"Audit", "Chat"}) || strings.Contains(dependencies, "ChatNode") {
		t.Fatalf("bad typed plan: %+v", plan)
	}
	if out, err = fixtureCommand(dir, "test", "./generated/...", "./cmd/nodes/..."); err != nil {
		t.Fatalf("compile aliases: %v: %s", err, out)
	}
	const prelude = `import "github.com/v-grabko1999/seagull-rpc/rpc"
 type Spare struct{}
 `
	for _, tc := range []struct{ name, body, want string }{
		{"empty", `var _ = rpc.NewNode[Spare]("none")`, "has no services"},
		{"duplicate name", `var _ = rpc.NewNode[ChatNode]("a")
var _ = rpc.NewNode[AuthNode]("a")`, "duplicate declaration of node profile"},
		{"duplicate marker", `var _ = rpc.NewNode[ChatNode]("a")
var _ = rpc.NewNode[ChatNode]("b")`, "duplicate declaration of node marker"},
		{"path", `var _ = rpc.NewNode[ChatNode]("../bad")`, "invalid node profile"},
		{"dynamic", `var key = "chat"
var _ = rpc.NewNode[ChatNode](key)`, "string constant"},
		{"anonymous", `var _ = rpc.NewNode[struct{}]("bad")`, "distinct named marker"},
		{"framework type", `var _ = rpc.NewNode[rpc.ServerOnly]("bad")`, "distinct named marker"},
		{"methods", `func (Spare) Method(){}
var _ = rpc.NewNode[Spare]("bad")`, "empty struct without methods"},
		{"nested", `func init(){rpc.NewNode[ChatNode]("chat")}`, "direct package declaration"},
		{"indirect call", `var f = rpc.NewNode[ChatNode]
var _ = f("chat")`, "direct package declaration"},
		{"pointer", `type Pointer struct{ *Spare }
var _ = rpc.NewNode[Spare]("bad")`, "embed marker Spare by value"},
		{"nonservice", `type Empty struct{ Spare }
var _ = rpc.NewNode[Spare]("bad")`, "missing service.Factory.Empty"},
		{"unexported", `type hidden struct{ Spare }
var _ = rpc.NewNode[Spare]("bad")`, "must be exported"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			out, err := generate(prelude + tc.body)
			if err == nil || !strings.Contains(out, tc.want) {
				t.Fatalf("expected %q, got %v: %s", tc.want, err, out)
			}
			if !maps.Equal(generatedSnapshot(t, dir), files) {
				t.Fatal("failed generation changed plan")
			}
		})
	}
	out, err = generate(`func NewNode[T any](s string) int {return 1}
 var _ = NewNode[ChatNode]("fake")`)
	if err != nil {
		t.Fatalf("unrelated function: %v: %s", err, out)
	}
	mono := generatedSnapshot(t, dir)
	if _, exists := mono[entrypoint]; exists || strings.Contains(out, "SG001") {
		t.Fatal("unrelated function retained profile")
	}
}

func TestNodeConnectionHooksGenerate(t *testing.T) {
	if testing.Short() {
		t.Skip("generates a separate consumer module")
	}
	dir := compositionFixture(t)
	if out, err := fixtureCommand(dir, "get", "github.com/v-grabko1999/seagull-rpc/rpcgen@v0.0.0"); err != nil {
		t.Fatalf("%v: %s", err, out)
	}
	source, err := os.ReadFile("testdata/customnode/node_connection.go")
	if err != nil {
		t.Fatal(err)
	}
	writeFixture(t, dir, "service/node_connection.go", string(source))
	if out, err := fixtureCommand(dir, "tool", "rpcgen", "-config", "seagull/rpcgen.json"); err != nil {
		t.Fatalf("generate: %v: %s", err, out)
	}
	app := generatedSnapshot(t, dir).require(t, "generated/server/application_gen.go")
	for _, want := range []string{"return f.NodeClient(base, profile)", "nodeServer: factory.NodeServer", "configure = a.nodeServer", "nodehost.Serve"} {
		if !strings.Contains(app, want) {
			t.Fatalf("missing %s", want)
		}
	}
	writeFixture(t, dir, "generated/server/custom_channel_test.go", `package server
import (
 "context"
 "errors"
 "net/http"
 "os"
 "path/filepath"
 "testing"
 "time"

 "fixture/contracts"
 "fixture/service"
 "github.com/v-grabko1999/seagull-rpc/channel"
 "github.com/v-grabko1999/seagull-rpc/client"
 "github.com/v-grabko1999/seagull-rpc/cluster"
 "github.com/v-grabko1999/seagull-rpc/cluster/nodehost"
 "github.com/v-grabko1999/seagull-rpc/rpc"
 rpcserver "github.com/v-grabko1999/seagull-rpc/server"
)
func TestCustomWorker(t *testing.T) {
 ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
 defer cancel()
 dir := filepath.Join(t.TempDir(), "authority")
 app, err := NewApplication(ctx, service.NewFactory(""))
 if err != nil { t.Fatal(err) }
 t.Cleanup(func(){ _ = app.Close() })
 reg := rpc.NewRegistry()
 app.Register(reg)
 closeNodes, err := app.ServeNodes(ctx, nil, dir, func(*http.ServeMux) (nodehost.ServerOptions,error) {
  t.Fatal("custom listener requested standard fallback")
  return nodehost.ServerOptions{}, nil
 })
 if err != nil { t.Fatal(err) }
 t.Cleanup(func(){ _ = closeNodes() })
 path := filepath.Join(dir, "worker.json")
 if err := IssueNode(dir, []string{"-custom-channel","-id","worker","-profile","auth","-out",path}, func() ([]byte,error) {
  t.Fatal("custom credentials requested a standard pin")
  return nil,nil
 }); err != nil { t.Fatal(err) }
 if _, err := os.Stat(filepath.Join(dir, "server.key")); !errors.Is(err, os.ErrNotExist) {
  t.Fatalf("custom listener changed server.key: %v", err)
 }
 credential, err := nodehost.Read(path)
 if err != nil || len(credential.PublicKey) != 0 { t.Fatalf("credential pin length=%d error=%v", len(credential.PublicKey),err) }
 cfg, err := credential.ClientConfig()
 if err != nil { t.Fatal(err) }
 plan := NodePlan("auth", BuildNodeAuth)
 options, err := plan.Client("memory://worker", "memory", credential.PublicKey)
 if err != nil { t.Fatal(err) }
 services, stop, err := plan.Build(ctx)
 if err != nil { t.Fatal(err) }
 t.Cleanup(func(){ _=stop() })
 worker, err := cluster.NewWorker(ApplicationVersion, 1, services...).Connect(ctx,cfg,options.Channel())
 if err != nil { t.Fatal(err) }
 t.Cleanup(func(){ _=worker.Close() })
 public := new(service.MemoryChannel)
 bus, err := rpcserver.New(nil,public)
 if err != nil { t.Fatal(err) }
 t.Cleanup(func(){ _=bus.Close() })
 if err := bus.Start(ctx,rpcserver.Config{Registry:reg,Authorize:func(context.Context,[]byte)(rpcserver.Authorization,error){
  return rpcserver.Authorization{Principal:channel.Principal{ID:"caller"}},nil
 }}); err != nil { t.Fatal(err) }
 caller, err := client.New(public.Dialer())
 if err != nil { t.Fatal(err) }
 t.Cleanup(func(){ _=caller.Close() })
 if err := caller.Start(ctx,client.Config{}); err != nil { t.Fatal(err) }
 var result contracts.Response
 if err := caller.Call(ctx,"Auth.Status",contracts.Request{},&result); err != nil { t.Fatal(err) }
 if got:=app.Gateway.Nodes()["worker"]; got.Calls!=1 || got.Transport!="memory" { t.Fatalf("worker did not execute RPC: %+v", got) }
}
`)
	if out, err := fixtureCommand(dir, "test", "./generated/...", "./cmd/nodes/..."); err != nil {
		t.Fatalf("compile: %v: %s", err, out)
	}
	deps, err := fixtureCommand(dir, "list", "-deps", "./cmd/nodes/auth")
	if err != nil {
		t.Fatalf("list custom worker dependencies: %v: %s", err, deps)
	}
	for _, forbidden := range []string{"github.com/v-grabko1999/seagull-rpc/channel/seagull", "github.com/v-grabko1999/seagull-rpc/cluster/nodehost/seagull", "github.com/gorilla/websocket", "github.com/pion/webrtc", "github.com/quic-go"} {
		if strings.Contains(deps, forbidden) {
			t.Fatalf("custom worker depends on %s", forbidden)
		}
	}
	binary := filepath.Join(t.TempDir(), "node")
	if out, err := fixtureCommand(dir, "build", "-o", binary, "./cmd/nodes/auth"); err != nil {
		t.Fatalf("build worker: %v: %s", err, out)
	}
	out, err := fixtureCommand(dir, "tool", "nm", binary)
	if err != nil {
		t.Fatalf("worker symbols: %v: %s", err, out)
	}
	for _, unwanted := range []string{"fixture/service.(*Factory).NodeServer", "fixture/service.(*Factory).Chat", "fixture/service.(*Factory).Audit"} {
		if strings.Contains(out, unwanted) {
			t.Fatalf("worker linked unused symbol %s", unwanted)
		}
	}
}
