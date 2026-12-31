# rpcgen and application composition

[CLI reference](../cmd/seagull/README.md) · [Configuration and profiles](../docs/distribution.md#configuration) · [ServerOnly example](integration/testdata/app/service/services.go)

The application’s `cmd/rpcgen` passes language drivers to `rpcgen.Main`. Run `go tool seagull generate` to update the RPC API, or invoke `go tool rpcgen -config seagull/rpcgen.json` directly. `go tool rpcgen -languages` returns a sorted JSON array of the registered drivers without loading application packages or writing outputs. The application owns its components, storage, schema, and resources.

## Request middleware

Define hooks on a request or on struct values it embeds. Run `go tool seagull generate` after changing the hooks. The [middleware walkthrough](../README.md#middleware) builds a validator and a service policy, then traces a chat message through the same mechanism.

| Generated file | What to inspect |
| --- | --- |
| `internal/generated/steps/prepare_gen.go` | Client preparation, validation, common middleware, and `ClientMiddleware` |
| `internal/generated/server/virtual_gen.go` | Virtual routes for TypeScript and JavaScript methods that need Go client steps |
| `internal/generated/server/services_gen.go` | Role requirements, `BeforeRoute` on the session owner, and the executor’s checks before each service method |

The [planner](plan.go) walks children before parents in each phase. Check the two paths in a duplicate-component diagnostic before sharing a component with request data. The [plan tests](plan_test.go) cover ordering and repeated components.

## Declare profiles in Go

Import `github.com/v-grabko1999/seagull-rpc/rpc` in the service package and declare a shared marker. This example shows the marker fields of the existing Chat and Video services.

```go
type AV struct{}

var _ = rpc.NewNode[AV]("chat-video")

type Chat struct{ AV }
type Video struct{ AV }
```

`func NewNode[Marker ~struct{}](name string) Marker` returns the type’s zero value. The [analyzer](nodes.go) resolves static declarations with `go/types`. Generation does not execute `init` or instantiate an application registry.

- Call `rpc.NewNode` directly from a package variable initializer in the service package. The profile name must be a string constant. Import aliases and type aliases are supported.
- Use a distinct named empty struct with no methods or type parameters. Embed that marker directly by value in every selected root. Named fields and indirect embeddings do not add a service. Embedding a pointer to an active marker is an error.
- Declare each profile and each marker once. A service can use several markers. Every profile must contain at least one exported root with RPC methods. A service marked `rpc.ServerOnly` cannot be a worker root.
- Names are up to 63 characters and match `^[a-z][a-z0-9]*(-[a-z0-9]+)*$`. The generator rejects names that map to the same Go function name, such as `a-1` and `a1`. Profiles and their roots are sorted.
- Without `NewNode` declarations the generator builds a single-process assembly, even if unused markers remain in service types. Remove the old `nodes` and `dependencies` sections from `rpcgen.json`. Even an empty `"nodes": {}` is rejected. Keep path and client settings in the file.

## RPC roots and private components

Declare a `Factory` struct in the service package. A public RPC service is built by an exported pointer receiver method matching the service name. The method takes `context.Context` first and returns a pointer to the service and an `error`.

```go
type Factory struct{}

func NewFactory(profile string) *Factory { return &Factory{} }

func (*Factory) Notes(ctx context.Context) (*Notes, error) {
    return NewNotes(), nil
}
```

`NewNotes` is an ordinary application constructor. The method can prepare dependencies, load [embedded settings](../config/README.md), reuse a pool from the factory, or create two independent implementations of one type. Private constructors can use whichever signatures suit the application. Use unexported helpers on the factory. A type merely having RPC-shaped methods does not make it an RPC service.

The generated server builds every root. A worker gets its own instance of the factory and builds only the selected roots. Applications with worker profiles must supply `func NewFactory(profile string) *Factory`. The `notes` worker passes `"notes"`. The stock server passes an empty string. A single-process application can pass its own factory directly to `api.NewApplication`.

Set required dependencies and initial values in `NewFactory`. Workers then call an optional `func (f *Factory) NodeFlags(flags *flag.FlagSet)` on the same instance. Validate flag-dependent inputs and open their resources in the service constructors, where errors can be returned. Factory fields are local to each process.

`func (f *Factory) Close() error` is optional. The generated release function uses `sync.OnceValue` to call it once, including on a constructor failure. If the managed worker exits before composition, for example because its credential is invalid, its runner closes the factory. The application decides how to close each resource. Create a new factory for each new application or worker.

## Server callbacks

When a worker needs an operation owned by the server, declare an exported interface in the service package, a concrete owner that embeds `rpc.ServerOnly`, and a dedicated factory method. In the [example](integration/testdata/app/service/factory.go), Chat and Audit share components.

```go
type Room interface {
    Increment(context.Context) (int, error)
}
type Owner struct {
    rpc.ServerOnly
    *room.Room
}

func (*Factory) Room(context.Context) (*Owner, error) {
    return &Owner{Room: room.NewRoom()}, nil
}

func (f *Factory) Chat(ctx context.Context, r Room) (*Chat, error) {
    f.prepare(ctx, r)
    return NewChat(f.middle, f.state), nil
}
```

Only explicitly declared server interfaces can follow the constructor’s context. Interfaces must be nonempty and non-generic, with exported methods. Methods take `context.Context` or `rpc.Request` first, use encodable types, and return `error` last. The server receives the real implementation. For worker callers, the generator creates a typed `RemoteRoom` and a control handler. Diagnostic `SG001` names the profile, root, parameter, and declaration. Each such call crosses the network. Build ordinary local dependencies inside the factory.

## Generated output

| File | Purpose |
| --- | --- |
| `internal/generated/server/services_gen.go` | Typed `BindX` functions, admission, handlers, and contract checks |
| `internal/generated/server/application_gen.go` | Application constructor, registrations, `ServeNodes`, cleanup, profiles, and private adapters |
| `cmd/nodes/<profile>/main.go` | One entry point per profile, calling a concrete `BuildNode…` function |
| `internal/generated/.rpcgen-files.json` | Relative paths and SHA-256 hashes for safe regeneration |
| `internal/generated/dependencies.json` | `services[]` with name, `factory`, and optional `admission`, plus `nodes[]` with name, `services`, and `serverOnly` |
| `internal/generated/clients` and each client’s `src/generated` | Wrappers selected by `clients.json` and the language drivers |

Each `nodes[].serverOnly[]` entry contains `root`, `dependency`, `declaration`, and `adapter`. The report describes RPC boundaries only. `api.NodeProfiles()` returns enabled profiles. `app.Gateway.Nodes()` returns the current worker state when a gateway is present. Test harnesses can use `api.NodeBuilders()`. Each worker executable calls one specific builder.

### Regeneration

[Output validation](files.go) compares the planned content with the previous checksum. All generated files are formatted and checked before the first write. An edited output stops generation. Identical files are left alone. A changed output is published by renaming a temporary file in the same directory. On a write failure, the generator restores changed files in reverse order. It preserves concurrent edits and reports a conflict.

A process can stop between file replacements. Before publication, the manifest records previous and planned hashes under `files` and `pending`. A restart recognizes either owned version even when the new plan differs. Unknown or edited content stays protected.

Without a manifest, rpcgen can create a missing file or adopt a byte-for-byte match. A `DO NOT EDIT` header alone does not authorize an overwrite. During migration, save hand edits and move verified obsolete outputs away from the generation directory. Commit `.rpcgen-files.json` alongside generated code. Removing a client or worker profile deletes only files in its output directory with the known checksum and rpcgen header. Other files remain available.

## Server integration

The scaffold performs these steps. In an existing server, import `internal/generated/server` as `api`, create the application, register public handlers, and mount the worker route before serving HTTP.

```go
app, err := api.NewApplication(ctx, service.NewFactory(""))
if err != nil { return err }
defer app.Close()

reg := rpc.NewRegistry()
app.Register(reg)
// Register any local notifications before attaching Virtual.
api.AttachVirtual(reg)
mux := http.NewServeMux()
signingKey, err := seagull.LoadServerKey()
if err != nil { return err }
defer clear(signingKey.Key)
dir := appdata.DefaultDir()
stopNodes, err := app.ServeNodes(ctx, mux, dir, nodeseagull.Server(dir, &signingKey))
if err != nil { return err }
defer stopNodes()
// Start the public RPC server with reg and the HTTP server with mux.
```

Import `github.com/v-grabko1999/seagull-rpc/cluster/nodehost/seagull` as `nodeseagull`. `seagull.LoadServerKey()` checks the deployed server identity against the embedded public key. Pass the same signer to the public RPC channel and `ServeNodes`. The worker’s `service.Factory.NodeServerKey()` returns the embedded server pin. Its credential is separate.

For a custom worker channel, set `Channel` in `Factory.NodeServer` and `Factory.NodeClient`. Pass `nil` as the standard factory in `app.ServeNodes` and issue credentials through `issue-node -custom-channel`. The standard issuer supplies `nodeseagull.Pin(seagull.LoadServerKey)` to `IssueNode`. The custom channel owns server trust. The gateway verifies each worker’s credential and profile.

The standard node channel disables compression by default. Public client sessions use Zstandard without a dictionary. To [configure worker compression](../protocol/README.md#servers-and-workers), pass `settings.Nodes` as the final argument to `ServeNodes`.

In the [example server](https://github.com/v-grabko1999/seagull_example/blob/main/internal/server/server.go), shutdown includes both the application and worker listener. For local notifications, register `reg.AfterSuccess("Chat.Send", wake)` before `AttachVirtual`. The notification handler must return without blocking. For manual registration, use `reg.RegisterService(api.BindChat(instance))`. Register each method once.
