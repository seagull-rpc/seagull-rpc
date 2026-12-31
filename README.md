# Seagull RPC

Start with a Go monolith. When a service needs its own capacity, embed a node marker in the service, regenerate, and start a worker. The gateway can send the same RPC to a local implementation or a remote worker. The method, its contract, and the code that calls it stay the same.

Write the contracts and service methods in Go. Seagull generates the server registrations, typed Go, TypeScript, and JavaScript APIs, callback bindings, and worker entry points. Your constructors decide how each process opens its database, cache, or other dependencies.

**Try a two-way RPC with Git and Go 1.26.5 or newer.**

These shell commands use `GONOPROXY` for Seagull so Go reads the current `main` branch from GitHub. A module proxy may still serve an older revision. The setting applies to the command only.

```sh
GONOPROXY=github.com/v-grabko1999/seagull-rpc go run github.com/v-grabko1999/seagull-rpc/examples/roundtrip@main
```

The [example](examples/roundtrip/main.go) starts a loopback server and a Go client. The client calls `Greeting.Hello`. Before returning the greeting, the server calls `Client.Format` on that same client. The program prints `HELLO, SEAGULL!` and shuts down.

[Architecture](#architecture) · [Go server](#go-server) · [Go client](#go-client) · [Middleware](#middleware) · [Network protocol](#network-protocol) · [Create a project](#create-a-project) · [Workers](#add-worker-nodes) · [Follow a chat message](#follow-a-chat-message)

[CLI reference](cmd/seagull/README.md) · [Code generation](rpcgen/README.md) · [Go example](examples/roundtrip/main.go) · [Browser SDK](https://github.com/v-grabko1999/seagull-rpc-ts) · [Chat application](https://github.com/v-grabko1999/seagull_example)

## What you can build

| You need | What Seagull provides | Where to start |
| --- | --- | --- |
| An API for several clients | Per-client method selection, typed calls, input validation, and server-side access checks | [Generate an API](#define-and-expose-an-api) |
| Reusable request policies | Embed a Go component once to share normalization, validation, admission, and side-specific checks | [Middleware](#middleware) |
| Live updates | Reverse RPCs, ordered events per recipient, and broadcasts that share encoding work | [Callbacks and broadcasts](#callbacks-and-broadcasts) |
| A desktop app with a web UI | A Go client for networking and application state, with Wails bindings for Vue | [Desktop chat](https://github.com/v-grabko1999/seagull_example/blob/main/clients/apps/wails/workspace.go) |
| A web application | A TypeScript client that runs in the browser and accepts a server-initiated WebRTC upgrade | [Browser SDK](https://github.com/v-grabko1999/seagull-rpc-ts/blob/main/README.md#browser) |
| Background workers | Placement by Go markers, generated entry points, capacity limits, and local execution when no worker is available | [Worker profiles](#add-worker-nodes) |
| Large payloads or peer communication | Input and duplex streams, resumable file transfers, and authorized peer routes | [Streams and uploads](#streams-and-uploads) |
| Account access | Session roles, application-defined guards, password sign-in, OAuth, and second factors | [Sessions](#session-state-and-access) · [Authentication](auth/README.md) |
| Operational visibility | A local admin server with traces and logs, or OTLP export to your collector | [Observe a call](#observe-a-call) |
| A different wire format or network stack | Interfaces for logical channels, serialization, compression, and channel protection | [Custom drivers](#custom-drivers) |

## Architecture

The generator runs at build time. The running gateway owns the client session and chooses where each request executes. Here the same service can run in the gateway or on a worker.

```mermaid
flowchart TB
    subgraph Build["Build time"]
        Source["Go contracts, services and node markers"] --> Gen["rpcgen"]
        Gen --> APIs["Typed client APIs"]
        Gen --> Registry["Server registrations"]
        Gen --> Nodes["Worker entry points"]
    end
    APIs -.-> Web["Browser · TypeScript"]
    APIs -.-> Go["Go client · CLI or Wails"]
    Registry -.-> Gateway
    Nodes -.-> Worker
    Web <-->|RPC and callbacks| Gateway["Gateway · session and access checks"]
    Go <-->|RPC and callbacks| Gateway
    Gateway -->|In process| Local["Local service"]
    Gateway -->|Delegate| Worker["Worker · selected services"]
    Local --> Store["Application storage"]
    Worker --> Store
```

With no workers connected, the gateway runs the service itself. The [chat](https://github.com/v-grabko1999/seagull_example) can also run `Chat` and `Video` separately or together on one worker. Each process gets its own service instances. The application decides which durable state they share.

The [architecture guide](docs/architecture.md) explains dependency direction, service composition, and state ownership. The [distribution guide](docs/distribution.md) covers worker registration, capacity, and routing.

## Go server

The server combines a method registry, an authorization policy, and a channel listener. A generated application wires them together in `internal/server`. You can also [use the packages directly](examples/roundtrip/main.go).

### Bind a method

The two-way example uses one small type for both directions. A handler receives the request context, the decoded input, and a pointer to the result.

```go
type Message struct{ Text string }

methods := rpc.NewRegistry()
rpc.Bind(methods, "Greeting.Hello", func(req rpc.Request, in *Message, out *Message) error {
    greeting := Message{Text: "Hello, " + in.Text + "!"}
    return req.Endpoint.CallContext(req, "Client.Format", &greeting, out)
})
```

A handler that can compute the result locally can fill `out` and return `nil`. Here the callback fills `out`. Passing `req` as the context preserves the deadline, cancellation, and trace. In a delegated call, `req.Endpoint` is the immediate peer. Use `req.Caller()` to identify the original caller.

### Accept connections

This excerpt uses the temporary server key from the example. The listener manages the connection, while `server.Config` supplies the application policy. A `nil` first argument to `server.New` leaves file storage disabled.

```go
listener := seagull.NewServer(seagull.ServerConfig{SignPriv: priv, KeyID: "demo"})
srv, err := server.New(nil, listener)
if err != nil {
    return "", err
}
defer srv.Close()
if err := srv.Start(ctx, server.Config{
    Registry: methods,
    Authorize: func(context.Context, []byte) (server.Authorization, error) {
        return server.Authorization{Permission: rpc.AllowOnly("Greeting.Hello")}, nil
    },
}); err != nil {
    return "", fmt.Errorf("start server: %w", err)
}
host := httptest.NewServer(listener.Handle())
defer host.Close()
```

The demo accepts anyone on its temporary loopback listener and permits only `Greeting.Hello`. For a deployed service, load a persistent [server identity](#server-identity), validate the caller’s credentials in `Authorize`, and mount `listener.Handle()` at `GET /rpc` on your HTTP server. The application owns the HTTP listener and its shutdown.

| Server hook | When to use it |
| --- | --- |
| `Authorize` | Inspect the credentials on every new logical session. Return the authorized context, permissions, principal, and optional cleanup. Return an error to reject the session. |
| `DefaultRole` | Set the role for newly opened sessions. The default is `guest`. |
| `OnSession` | Track a ready endpoint for events or make a callback. Watch `s.Done()` to release session-owned resources. |
| `StoreFactory` | Supply a store for the lifetime of each logical session. The default store is in memory. |
| `AllowPeer` | Authorize a specific pair of sessions and a peer method. Peer calls are disabled by default. |

If another goroutine depends on work done in `OnSession`, signal its completion explicitly. The remote client can finish connecting before your server hook returns.

## Go client

Create a `client.Client` for the connection lifetime. Register any incoming methods before `Start`. The client below provides the formatting callback used by the server.

```go
callbacks := rpc.NewRegistry()
rpc.Bind(callbacks, "Client.Format", func(_ rpc.Request, in *Message, out *Message) error {
    out.Text = strings.ToUpper(in.Text)
    return nil
})

dialer := seagull.NewClient(seagull.ClientConfig{
    URL:     "ws" + strings.TrimPrefix(host.URL, "http"),
    SignPub: pub,
    KeyID:   "demo",
    Upgrade: seagull.WS,
})
c, err := client.New(dialer)
if err != nil {
    return "", err
}
defer c.Close()
if err := c.Start(ctx, client.Config{Registry: callbacks}); err != nil {
    return "", fmt.Errorf("start client: %w", err)
}

var reply Message
if err := c.Call(ctx, "Greeting.Hello", &Message{Text: "Seagull"}, &reply); err != nil {
    return "", fmt.Errorf("call Greeting.Hello: %w", err)
}
return reply.Text, nil
```

The example selects WebSocket explicitly so it runs locally without ICE. Leave `Upgrade` unset for the standard Go profile, which advertises QUIC. Use the public key provisioned by the application to recognize the server. Supply application credentials separately through `client.Config.Credentials`.

| Go client operation | Behavior |
| --- | --- |
| `c.Call(ctx, method, args, &out)` | Start a unary RPC on the active session. Several goroutines can call concurrently. |
| `c.Session()` | Return the current session, or `nil` before the first connection. A returned session may already be closed. Check `s.Done()`. |
| `s.ID()`, `s.Stats()` | Inspect the logical ID, active transport, path ID, and migration epoch. |
| `c.GetRole()` | Read the role confirmed by the server. A disconnected client returns an empty role. |
| `s.Done()` | Stop work tied to this particular session. Discard private views and subscriptions when the session ends. |
| `c.Disconnected()`, `c.Reconnect(ctx)` | Detect connection loss and request another session. Read the new disconnect signal after reconnecting. |
| `c.Close()` | End the client lifetime and release channel resources. |

A server-initiated logout replaces the session automatically. A normal route change preserves it. Bind long-lived UI state to the current session ID so a late result from the previous user cannot update the new user’s screen.

## Network protocol

The standard Seagull channel starts on WebSocket. The server chooses an upgrade from the profiles advertised by the client. A browser normally advertises WebRTC. Go clients, Wails, and workers normally advertise QUIC over ICE. The channel handles signaling, extra connections, and streams.

```mermaid
sequenceDiagram
    participant C as Client
    participant G as Go gateway
    participant S as Service
    C->>G: Open WebSocket and start handshake
    G-->>C: Signed handshake response
    C->>G: bootstrap with credentials and profiles
    G->>G: Authorize and reserve session ID
    G-->>C: ready with session ID, role and formats
    Note over C,G: RPCs can start now
    opt Background upgrade offered by server
        G->>C: prepare WebRTC or QUIC
        Note over C,G: Exchange signaling on the old path
        alt Candidate connects
            C->>G: Handshake and attach on candidate
            G-->>C: attached on candidate
            C->>G: route attached on old path
            G->>C: commit
            C-->>G: committed
            G->>C: active on new path
            Note over C,G: Same session. Old path drains.
        else Negotiation fails before cutover
            Note over C,G: Keep the working WebSocket
        end
    end
    C->>G: Request 1 · Greeting.Hello
    G->>S: Invoke handler
    S->>G: Ask the caller to format the greeting
    G->>C: Callback 2 · Client.Format
    C-->>G: Result 2
    G-->>S: Formatted greeting
    S-->>G: Return the result
    G-->>C: Result 1
```

The client can make calls as soon as the session is ready. The example above stays on WebSocket. With an upgrade enabled, calls can continue while the channel negotiates another path.

The diagram uses short control names and illustrative request IDs. Bootstrap and route messages live under `_seagull.control.`. Signaling may take several exchanges. The [wire protocol](docs/protocol.md#7-channel-lifecycle-migration-drain-and-fallback) distinguishes the attachment acknowledgement from the switch to the new path.

A failed upgrade keeps a healthy route. If an active path fails, the channel may fall back to another live path. A full reconnect creates a new session, even with a resumption ticket. An interrupted write may already have committed, so Seagull leaves the retry decision to the application.

## Create a project

Use the Go version in [go.mod](go.mod) or newer and put Go’s binary directory on your `PATH`. Install the CLI from `main`. It records the exact Go revision in your application’s `go.mod`. The following project uses the native Go client.

```sh
GONOPROXY=github.com/v-grabko1999/seagull-rpc go install github.com/v-grabko1999/seagull-rpc/cmd/seagull@main
seagull new notes --module example.org/notes --go-only
cd notes
go tool seagull module notes
go tool seagull service Notes --clients native
go tool seagull contract Notes Echo --public
go tool seagull check
go run ./cmd/server
```

To create a browser and desktop app, follow the [frontend setup](cmd/seagull/README.md#browser-and-desktop-clients). Pass `--driver` with the path to the TypeScript SDK checkout. The browser and Wails scaffolds use the SDK’s UI templates. Use `--clients pwa,wails` when assigning service methods to these clients.

| Scaffold option | Output |
| --- | --- |
| Default | A TypeScript browser client with a Vue UI and a Wails app with separate builds |
| `--api-only` | TypeScript and Go APIs without UI packages or npm dependencies |
| `--go-only` | The `native` Go client without a browser driver |
| `--framework DIR`, `--driver DIR` | Local checkouts recorded as relative Go module replacements where used |

Frontend builds use Node.js 24.15+ and npm. Wails also requires its platform libraries. Run `make pwa` to embed the browser frontend, start `./bin/seagull-server`, and open [the local server](http://127.0.0.1:8787/). Run `make wails` to build the desktop app, then start `./bin/seagull-desktop`. The [starter Wails screen](gen-clients/wails3/client/home.go.tmpl) connects and displays the session role and transport. Local Go services registered with `application.NewService` own workflows and state. Vue renders results and sends user actions.

### Call the generated API

Leave `go run ./cmd/server` running. In a second terminal, return to the `notes` project root. Run `mkdir -p cmd/reader` and create `cmd/reader/main.go` with the following code. This client uses the server public key generated by the CLI and the typed `native` API selected for `Notes`.

```go
package main

import (
	"context"
	"fmt"
	"log"
	"time"

	"example.org/notes/contracts"
	native "example.org/notes/internal/generated/clients/native"
	"example.org/notes/seagull"
	transport "github.com/v-grabko1999/seagull-rpc/channel/seagull"
	"github.com/v-grabko1999/seagull-rpc/client"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	pub, err := seagull.ServerPublicKey()
	if err != nil {
		return err
	}
	conn, err := client.New(transport.NewClient(transport.ClientConfig{
		URL:     "ws://127.0.0.1:8787/rpc",
		SignPub: pub,
		KeyID:   "local",
	}))
	if err != nil {
		return err
	}
	defer conn.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := conn.Start(ctx, client.Config{}); err != nil {
		return err
	}
	api := native.New(conn)
	q := &contracts.NotesEchoRequest{Value: "hello"}
	var reply contracts.NotesEchoResponse
	if err := api.Notes().EchoContext(ctx, q, &reply); err != nil {
		return err
	}
	fmt.Println(api.GetRole(), reply.Value)
	return nil
}
```

Run `go run ./cmd/reader` from the project root. You should see `guest hello`. The generated `EchoContext` method chooses the RPC name, runs any [client middleware](#middleware) and sends the request on the same session.

### Server identity

`seagull new` creates a server identity. For a published example without either key file, run `go tool seagull key init` from that example. If either file already exists, the command reports an error and preserves it.

- Commit the public `seagull/server.pub`. The browser, Wails, and standard worker builds embed it. Keep the private `.seagull/rpc.key` on the server and include its signed rotation history in backups. A server launched from `bin/` locates `.seagull/` beside `bin/`.
- `go tool seagull key rotate` updates the current identity and signs the transition. Update the private file on every server instance and restart them. Clients and workers learn missing transitions when they connect.
- `go tool seagull key reset` creates a new identity for an independent deployment or trust reset. Rebuild and deploy the server, browser client, Wails app, and all workers. User permissions, accounts, and worker credentials are separate from server identity.

[Server identity and rotation](cmd/seagull/README.md#server-key) · [Wire protocol](docs/protocol.md#signing-key-rotation)

## Define and expose an API

`go tool seagull` runs inside a generated application. It keeps client API generation rules in `seagull/clients.json`.

| Command after `go tool seagull` | Effect |
| --- | --- |
| `generators` | List client scaffold modules and their RPC languages |
| `client studio --generator wails3` | Scaffold a desktop client with a Go connection and local Wails bindings |
| `client bot --lang go` | Add a Go client with an empty API |
| `client kiosk --lang javascript` | Generate an ES module and a local copy of the browser client |
| `client bot --remove` | Remove the client from generation rules and delete its unchanged generated files |
| `service Notes --clients pwa,wails` | Generate eligible methods for the two clients |
| `contract Notes Archive --roles editor,admin` | Generate the contract and register a server-side role requirement |
| `contract Notes Create --guard Member` | Embed the existing `Member` component and inherit the service's client list |
| `contract Notes Export --public --stream duplex --clients bot` | Add a duplex streaming contract with its own client rule. Use `--stream input` for a client-to-server stream |
| `clients Notes --clients pwa,wails,kiosk` | Change the service-wide list while preserving method-specific rules |
| `clients Notes.Export --clients none` | Exclude the method from all generated client APIs |
| `clients Notes.Export --clients inherit` | Restore inheritance from the service rule |

A method-specific rule replaces its service rule. Generation defaults to an empty API when no rule applies. The server enforces authorization on every request, including hand-written calls. Run `go tool seagull generate` after editing contracts or rules. `check` regenerates the API and runs Go tests.

### Application layout

- `contracts/` declares requests, responses, and policies. `internal/service/` implements RPC services and the application factory. Keep business logic in ordinary Go packages such as `internal/modules/<name>/`.
- `cmd/server/` passes optional UI assets to `internal/server/`. The server registers services and coordinates sessions, worker nodes, and events.
- `clients/apps/<name>/` owns each frontend's workflows, state, and connection. Use `clients/shared/{src,assets,data}` for shared components, images, fonts, and public data. Each executable has an entry point in `cmd/<name>/`.
- `rpcgen` writes Go output to `internal/generated/{clients,steps,server}` and `cmd/nodes`. Browser language drivers write to `clients/apps/<name>/src/generated`. Wails uses the Go RPC client and imports UI bindings from `frontend/bindings/`. Run `make wails-bindings` to generate the local bindings, or `make wails` to generate both APIs and build the app.
- `cmd/rpcgen` registers the [language drivers](rpcgen/language.go). `Name` identifies the driver, `Runtime` selects the implementation and Local or Virtual mode, and `Generate` receives the filtered methods.
- `seagull/config/` contains application-defined [embedded INI and JSON](config/README.md). The application creates and closes its resources. The scaffold needs no database. The [chat factory](https://github.com/v-grabko1999/seagull_example/blob/main/internal/service/factory.go) shows shared storage. An optional [standalone cache](https://github.com/v-grabko1999/cache) is available as a separate Go module.

`api.NewApplication(ctx, service.NewFactory(""))` calls the application factory. A generated worker passes its profile name to `NewFactory` and builds the selected services. `app.Register(registry)` registers services and `app.Close()` runs application cleanup. The CLI creates factory methods such as `func (*Factory) Notes(context.Context) (*Notes, error)`. Implement their bodies in your application.

### Tracing a change across the application

The application monorepo keeps a UI action, its generated API, Go contract, handler, and storage calls together. The CLI creates `AGENTS.md` and skills in `.agents/skills/`. For graph-based navigation, connect [CodeGraphContext MCP](https://github.com/CodeGraphContext/CodeGraphContext#quick-start) to your coding agent and index the application root. Start at a button handler, follow the typed call, and match the RPC name in the client to the server registration. Check callers before changing a field. For a request that actually ran, use the traces in the local admin panel.

### Method signatures

The [generator](rpcgen/README.md) resolves paths relative to `seagull/rpcgen.json`. To use another configuration, run `go tool rpcgen -config path/to/rpcgen.json`.

- A typical server method has the signature `Method(r rpc.Request, q *contracts.Request, out *contracts.Response) error`. An optional stream argument comes before the response.
- Declare incoming client methods as Go interfaces with matching signatures and list them in `clientServices`, with `server` or `peer` as the allowed caller. The generator creates separate registry bindings. An incoming peer request carries a server-verified `Request.PeerID`.

## Middleware

A request can carry reusable Go code as well as data. For example, embed `Member` to require a room membership and `Text` to trim and check a message. Define the hooks on those types, regenerate, and every request that embeds them gets the same checks. The generated code makes ordinary Go method calls. You can set a breakpoint in any hook.

[Try it on Notes.Echo](#add-middleware-to-notesecho) · [Read the chat contract](https://github.com/v-grabko1999/seagull_example/blob/main/contracts/chat.go#L45) · [See the generator](rpcgen/plan.go)

### When each hook runs

| Hook | Where and when it runs | Typical use |
| --- | --- | --- |
| `Prepare()` | On a pointer receiver, before any validation on that side | Trim a string or fill a default |
| `Validate() error` | After all preparation on that side | Return `rpc.Invalid("Body", "Enter a message")` for a specific input |
| `Middleware(r rpc.Request) error` | On both sides, after validation | Read the session and populate private request state |
| `ClientMiddleware(r rpc.Request) error` | In the client steps, immediately after the same component’s `Middleware` if present | Check local state or fill a client-specific field |
| `BeforeRoute(r rpc.Request) error` | At the gateway, before worker selection and before the executor’s `Prepare` | Check a grant held by the session owner |
| `ServerMiddleware(r rpc.Request) error` | On the chosen executor, immediately after the same component’s `Middleware` if present | Enforce a service policy before calling the handler |

For a generated call to a server method, the order is **client steps → gateway admission → executor steps → handler**. Within each set of steps, `rpcgen` walks embedded struct values in declaration order, children before parents. It runs all preparation, then all validation, then each component’s common and side-specific middleware together. A failed check stops the call. If `BeforeRoute` denies access with a 401 or 403, generated code can still run preparation and validation to report a malformed input first. No worker or service handler runs on that path. The same admission check applies to unary calls, batch items and streams.

- **Go and Wails** run client steps locally. They may change the request you pass in. Use a fresh request per concurrent call.
- **TypeScript and JavaScript** use a [virtual client](virtual/layer.go) when Go steps are needed. For example, `VirtualChat.Send` runs those steps on the gateway with a read-only session and forwards the result to `Chat.Send` in the same RPC. Only transmitted fields reach the server request. For callbacks and peer calls, virtual preparation is a separate RPC, so the gateway can see those arguments.
- **The executor** runs its own checks even if the caller uses a raw RPC. Keep normalization idempotent. `BeforeRoute` can see values already prepared by the client, but it must also handle unprepared input. Treat its argument as read-only. With a manual registry, install `rpc.BeforeRoute` before `rpc.Bind` for the same method and request type.

### Add middleware to Notes.Echo

Continue the [Go-only project](#create-a-project). Leave the scaffolded `NotesEchoRequest` and its `rpc.Public` marker in place. Create `contracts/echo_policy.go`.

```go
package contracts

import (
	"strings"

	"github.com/v-grabko1999/seagull-rpc/rpc"
)

// Prepare trims the value before validation.
func (q *NotesEchoRequest) Prepare() { q.Value = strings.TrimSpace(q.Value) }

// Validate rejects empty values on both sides.
func (q *NotesEchoRequest) Validate() error {
	if q.Value == "" {
		return rpc.Invalid("Value", "Enter some text")
	}
	return nil
}

// EchoLimits supplies the size limit for this service.
type EchoLimits interface {
	MaxEchoBytes() int
}

// ServerMiddleware checks the limit configured on the executor.
func (q *NotesEchoRequest) ServerMiddleware(_ rpc.Request, limits EchoLimits) error {
	if len(q.Value) > limits.MaxEchoBytes() {
		return rpc.Invalid("Value", "Text exceeds the service limit")
	}
	return nil
}
```

Add `internal/service/echo_limit.go` to implement the policy on the existing service.

```go
package service

// MaxEchoBytes limits the size of one normalized echo.
func (*Notes) MaxEchoBytes() int { return 256 }
```

Run `go tool seagull check`, restart the server and run `go run ./cmd/reader` again. Change `Value` in the [Go client](#call-the-generated-api) to try the following inputs.

| Input | Expected result |
| --- | --- |
| `"  hello  "` | `guest hello` |
| `"   "` | Code 400, field `Value`, message `Enter some text` |
| `strings.Repeat("x", 257)` with the `strings` import | Code 400, field `Value`, message `Text exceeds the service limit` |

Open `internal/generated/steps/prepare_gen.go` to see the client calls to `Prepare` and `Validate`. In `internal/generated/server/services_gen.go` the server repeats those checks and calls `q.ServerMiddleware(r, s)` before `s.Echo(r, q, out)`. The second argument is the service instance, so its methods must satisfy `EchoLimits`. The contract needs no import of the service package.

Use the same optional second argument for `BeforeRoute` to receive the gateway service. A `ClientMiddleware` can take `*ClientContext` from the contracts package. A shared `Middleware` with a second argument must accept what both sides supply. Keep service-specific dependencies in the side-specific hook.

### Compose checks across methods

The [chat request](https://github.com/v-grabko1999/seagull_example/blob/main/contracts/chat.go#L123) combines three components.

```go
type SendRequest struct {
    Member
    Text
    Operation
}
```

1. The client runs `Text.Prepare`, `Text.Validate`, `Operation.Validate` and `Member.Auth.Middleware`. `Auth` reads the current display name from the session into an unexported field.
2. At the gateway, `Member.BeforeRoute` checks the room grant. Then `SendRequest.BeforeRoute` receives a `DeliveryObserver` implemented by the gateway’s `Chat` service and records the operation ID for tracing.
3. The executor repeats the text and operation checks, then runs `Member.Auth.Middleware` to read the name from its own session view. `Member.BeforeRoute` runs only on the gateway. [`Chat.Send`](https://github.com/v-grabko1999/seagull_example/blob/main/internal/service/services.go#L58) calls `Auth.Check` and compares the authenticated caller with `q.User()`. The store checks the grant again when writing the message.

Embed components by value. A named field does not add steps. Only methods declared on a component count, so a promoted method does not run again on the parent. If two branches share a component without input fields, the generator runs it once per phase and copies the result by Go assignment. Reference fields remain shared. If a repeated component has exported request data and an active hook, the generator reports both paths.

### Report a field error

`rpc.Invalid` returns a structured error. In Go, use `errors.As` to read it even when another function wraps it.

```go
var problem *rpc.Error
if errors.As(err, &problem) && problem.Code == rpc.InvalidArgument {
    fmt.Println(problem.Field, problem.Msg)
}
```

In TypeScript, catch [`RpcError`](https://github.com/v-grabko1999/seagull-rpc-ts/blob/main/README.md#middleware) and read `code`, `field` and `message`. The alternative `Validate() (bool, string)` reports the component path on failure. Use `rpc.Invalid` when the UI needs a particular input name. Use `registry.SetErrorMapper` to translate returned application errors into RPC errors consistently.

## Session state and access

Choose what to expose at three points. `seagull/clients.json` controls which methods appear in a generated API. `server.Config.Authorize` grants a connection access through `rpc.Permission`. A request’s role or guard decides whether the current user may run it. The last two checks still apply to hand-written clients.

- Embed `rpc.Public` for a request that needs no additional access check. A connection restricted to `rpc.AllowOnly("Notes.List")` still cannot call `Notes.Archive`, even after an administrator signs in.
- Embed `rpc.Protected` with a `roles` tag to allow one of several roles. The generator registers this rule on the server. For manual registration, use `registry.RequireRoles("Notes.Archive", "editor", "admin")`.
- For application-specific access, embed `rpc.Protected` in the component that declares the actual check. A server request can use `Middleware`, `ServerMiddleware` or `BeforeRoute`. A protected client callback needs `Middleware` or `ClientMiddleware` on the receiving side. An empty stub does not count.

```go
type ArchiveRequest struct {
    rpc.Protected `roles:"editor,admin"`
    ID string
}
```

### Sign in and sign out

1. The server assigns `DefaultRole` when it creates the session. After verifying an account, call `r.Session.SetIdentity(r, userID, "editor")` and handle the error. The role is replicated to clients. The internal user ID stays on the server.
2. Read the role with `GetRole()` in Go or TypeScript. The session owner can call `SetRole` or `ResetRole` to change the role while keeping the account and its data.
3. For a local write, run the transaction inside `r.WithIdentity(func(userID string, role rpc.Role) error { ... })`. Logout and identity changes wait for that function to finish. Do not change identity inside it. A worker has a replica and must check the grant in shared storage at write time.
4. In a dedicated logout handler, `return r.Session.Reset(r)`. After the reply, standard clients reconnect with a new session ID, a fresh store and the initial role. Drop private UI state tied to the old ID.

A handler writes replicated application data with `r.Session.Set(r, "locale", "en")` and reads it with `r.Session.Get("locale")`. Check the write error before continuing. A successful write includes the replica acknowledgement. Keep server-only secrets out of replicated values. The prefix `_seagull.` is reserved.

The optional [auth package](auth/README.md) integrates Limen for passwords, OAuth and second factors. See [session authorization](docs/architecture.md#session-authorization-and-recovery) and the [chat’s sign-in and logout code](https://github.com/v-grabko1999/seagull_example/blob/main/internal/service/sessions.go).

## Callbacks and broadcasts

Use a **callback** when the server needs an answer from one client. The [round trip](examples/roundtrip/main.go) uses `req.Endpoint.CallContext` inside a request. A server holding a `*server.Session` can also use `s.Call(ctx, method, args, &out)`. Register the receiving methods in `client.Config.Registry` before `Start`.

For generated callbacks, define a Go interface in `contracts/` and list it under `clientServices` with `server` as the allowed caller. The generator creates the client bindings and, for unary callbacks, a typed broadcast helper such as `BroadcastInboxReceive`.

Use a **broadcast** to enqueue an event for many recipients. Create one collection for the server and attach each session in `OnSession` before relying on its subscription.

```go
subscribers := rpc.NewSessions(512)
cfg.OnSession = func(s *server.Session) {
    subscribers.Track(s.Endpoint())
}
```

From a handler, pass the request context to preserve tracing. The filter receives a read-only view of each session.

```go
subscribers.BroadcastContext(r, func(s *rpc.Session) bool {
    return s.GetRole() == "editor"
}, "Inbox.Receive", event)
```

Delivery is asynchronous. Treat the event and everything it references as immutable after enqueueing. Each recipient gets events in queue order. A full queue, a failed callback or a missing acknowledgement ends that session. The default limit is 64 pending events per session. Applications own history and replay. The [chat event reader](https://github.com/v-grabko1999/seagull_example/blob/main/internal/service/events.go) reads committed messages from storage.

With the standard drivers, a broadcast serializes the event once. Matching batches share compressed bodies by mode and dictionary. Each channel still protects its own frames. See the [broadcast format](protocol/README.md#broadcast-frames).

### Batch independent calls

`c.CallBatch` and `s.CallBatch` group up to 128 unary calls. In the [Go example](examples/roundtrip/main.go), replace the final block starting at `var reply Message` with the code below. Each operation can succeed or fail independently and may run in parallel. Replies and errors follow input order.

```go
var first, second Message
failures, err := c.CallBatch(ctx, []rpc.BatchCall{
    {Method: "Greeting.Hello", Args: &Message{Text: "Ada"}, Reply: &first},
    {Method: "Greeting.Hello", Args: &Message{Text: "Lin"}, Reply: &second},
})
if err != nil {
    return "", err
}
for _, failure := range failures {
    if failure != nil {
        return "", failure
    }
}
return first.Text + " " + second.Text, nil
```

The outer error reports a failure of the batch RPC itself. Some operations may already have committed. Use application operation IDs if you need safe retries.

## Streams and uploads

| Task | Server or receiving client | Calling Go client |
| --- | --- | --- |
| Send bytes with a request | `rpc.BindStream` with an `io.Reader` argument before the reply | `c.OpenStream(ctx, method, args)`, then write the bytes |
| Exchange bytes in both directions | `rpc.BindDuplex` with an `rpc.Duplex` argument | Read and write concurrently, then `CloseWrite()` when the input is complete |
| Talk to another session | Register a peer service and authorize the pair and method in `AllowPeer` | `c.CallPeer` returns the route used. `c.OpenPeerStream` also exposes bytes |
| Upload a file | Supply a [`server.FileStorage`](server/storage.go) to `server.New` | `c.Upload(ctx, client.UploadOptions{Destination: name, Size: size}, source)` with an `io.ReadSeeker` |

Keep the context alive until the stream ends. Read the data you need before calling `stream.Result(&out)` once. It discards any unread bytes and releases the stream. Generated Go streams return a typed reply from `Result()`. Use `Close()` to abandon a call. See [chat export](https://github.com/v-grabko1999/seagull_example/blob/main/internal/service/chat_export.go) and [video streaming](https://github.com/v-grabko1999/seagull_example/blob/main/internal/service/video.go).

A peer interface uses `peer` in `clientServices`. Set `client.Config.PeerRegistry` and optionally `PeerPermission`. The server verifies the sender and supplies `Request.PeerID`. A direct stream needs a compatible active `PeerDriver` on both sides. Other authorized calls can use the relay.

For uploads, `FileStorage.Begin` creates a temporary `PendingFile`. `Commit` publishes a complete file atomically and `Abort` removes partial data. Implement `FileLookup` to reuse existing content. `UploadOptions.OnProgress` reports confirmed bytes. [Upload implementation](client/upload.go)

## Custom drivers

The Go client accepts a [`channel.Dialer`](channel/channel.go) and the server accepts a `channel.Listener`. Each creates a logical `channel.Conn`. The driver owns physical connections, negotiation, extra streams, cancellation, statistics and shutdown. The standard [Seagull channel](channel/seagull/seagull.go) implements the complete WebSocket, WebRTC and QUIC lifecycle.

| Change | Go integration point | Example or reference |
| --- | --- | --- |
| Network channel | Pass a dialer to `client.New` and a listener to `server.New`. Worker factories may supply `NodeServer` and `NodeClient` | [In-memory channel](channel/independent_test.go) |
| Message format | Set `Serializer` on the client and server configs | [Serializer contract](serialization/serialization.go) |
| Compression | Set `Compressor` on both ends, leaving built-in compression settings unset | [Compression driver](compression/compression.go) |
| Channel protection | Configure a matching provider in the Seagull channel | [Protection provider](channel/seagull/protection/protection.go) |
| Browser implementation | Pass a logical channel to `new RpcClient({ channel })`. Import the standard `SeagullChannel` from `@seagull/rpc/seagull` | [TypeScript channel tests](https://github.com/v-grabko1999/seagull-rpc-ts/blob/main/test/logical-channel.test.ts) |

Standard Seagull uses MessagePack. Client connections default to `rpc.CompressionZstd` without a dictionary. Worker links default to `rpc.CompressionOff`. For `rpc.CompressionDictionary`, supply the Zstandard dictionary on the server. See [configuration, negotiation and examples](protocol/README.md).

A driver can register [private control RPCs](channel/controls.go) between `Open` and `Ready`. `channel.BindControl(session.Controls, "probe", handler)` registers `_seagull.control.driver.probe`. The other end calls `session.Controls.Call(ctx, "probe", req, &reply)`. Browser channels receive `options.controls`.

## Add worker nodes

A project without `rpc.NewNode` declarations builds a single server. To add a worker for Notes, import `github.com/v-grabko1999/seagull-rpc/rpc` in the service package and add a marker to the existing service type.

```go
type NotesNode struct{}

var _ = rpc.NewNode[NotesNode]("notes")

type Notes struct{ NotesNode }
```

A profile contains services that directly embed its marker by value. A service can join multiple profiles. See the [Chat and Video profiles](docs/distribution.md#configuration) for both independent and combined workers. Remove the declarations and rebuild to return to a single server.

```sh
go tool seagull generate
go tool seagull build
./bin/seagull-server
```

From the same directory in another terminal, issue a dedicated worker credential and start the worker.

```sh
./bin/seagull-server issue-node -id notes-1 -profile notes -out notes-1.node.json
./bin/seagull-node-notes -config notes-1.node.json -server http://127.0.0.1:8787
```

The server always contains every implementation. Workers can join and leave without a server restart. The gateway selects a worker for each root request. Local dependencies remain Go method calls. A factory that takes an explicit [server-only interface](rpcgen/README.md#server-callbacks) receives a typed adapter on a worker. The generator emits `SG001` when this adds a network call.

If no worker is available, the server handles the request locally. Calls with unknown outcomes are never retried automatically. The application is responsible for shared state, receipts, and event recovery. The [chat example](https://github.com/v-grabko1999/seagull_example/blob/main/README.md) uses shared SQLite. See the [worker guide](docs/distribution.md) for configuration, credentials, and migration.

## Follow a chat message

[Run the example](https://github.com/v-grabko1999/seagull_example#readme) and send a room message. Follow the same `OperationID` from the submit button to the database and back.

| Step | Go to the code |
| --- | --- |
| Submit | In the browser, [the form](https://github.com/v-grabko1999/seagull_example/blob/main/clients/apps/pwa/src/pages/ChatPage.vue#L11) passes text to [the TypeScript store](https://github.com/v-grabko1999/seagull_example/blob/main/clients/apps/pwa/src/stores/chat.ts#L161). On desktop, [the Wails binding](https://github.com/v-grabko1999/seagull_example/blob/main/clients/apps/wails/bridge.go#L264) calls [the Go client](https://github.com/v-grabko1999/seagull_example/blob/main/clients/apps/wails/internal/client/chat.go#L92). |
| Check and route | [`SendRequest`](https://github.com/v-grabko1999/seagull_example/blob/main/contracts/chat.go#L123) composes the [middleware](#compose-checks-across-methods). The [profiles](https://github.com/v-grabko1999/seagull_example/blob/main/internal/service/nodes.go#L7) let the gateway run `Chat.Send` locally or delegate to a `chat` or `chat-video` worker. |
| Commit | [`Chat.Send`](https://github.com/v-grabko1999/seagull_example/blob/main/internal/service/services.go#L58) calls [`Room.Add`](https://github.com/v-grabko1999/seagull_example/blob/main/internal/modules/room/room.go#L38). [SQLite](https://github.com/v-grabko1999/seagull_example/blob/main/internal/storages/db_sql/room.go#L80) checks the active grant and operation receipt in the write transaction. |
| Deliver | [The event reader](https://github.com/v-grabko1999/seagull_example/blob/main/internal/service/events.go#L17) finds the committed message. [The gateway](https://github.com/v-grabko1999/seagull_example/blob/main/internal/server/server.go#L80) queues `Inbox.Receive` for signed-in subscribers. |
| Display | [The browser](https://github.com/v-grabko1999/seagull_example/blob/main/clients/apps/pwa/src/transport.ts#L68) and [the desktop client](https://github.com/v-grabko1999/seagull_example/blob/main/clients/apps/wails/internal/client/client.go#L40) receive the callback. The event may arrive before the reply to `Chat.Send`. |

If the reply is lost, repeat the same operation ID and body. The chat uses the stored receipt to recognize the original write. Its [browser retry test](https://github.com/v-grabko1999/seagull_example/blob/main/test/pwa-retry.mjs) exercises this case.

## Observe a call

Run `./bin/seagull-server -dev -dev-port 6060` and open the [loopback admin panel](http://127.0.0.1:6060/) on the server host. A worker on the same host can send traces with `-telemetry=otlp -otlp-endpoint http://127.0.0.1:6060`. Open a request from its log entry to see spans and reverse RPC calls. Other views show sessions, workers, and public-key history.

| Mode | Configuration |
| --- | --- |
| Collection disabled | Run without telemetry flags or use `-telemetry=off` |
| Local collection | Call `dev.Local(ctx)` or use `-telemetry=local`. Pass `rt.Context()` to the application and close the runtime after shutdown |
| Separate HTTP listener | Use `rt.StartAdmin(port)`, `rt.URL()`, and `rt.StopAdmin(ctx)`. Port `0` requests an available port. History stays in memory after the listener stops |
| OTLP export | Call `dev.Export(ctx, endpoint)` or use `-telemetry=otlp -otlp-endpoint http://127.0.0.1:4318`. No admin listener runs in this mode |

The [telemetry interfaces](telemetry/telemetry.go) also reach channel drivers. A factory can take `telemetry seagull.Telemetry` and `logger seagull.Logger` after its `context.Context`. Preserve telemetry for deferred work with `s.telemetry.Capture(ctx)`. See the [chat factory](https://github.com/v-grabko1999/seagull_example/blob/main/internal/service/factory.go) and the [service telemetry example](example_test.go). `session.Stats()` returns the active route, epoch, and resumption state. `Client.SpeedTest` and `Client.ServerSpeedTest` measure the active channel. The server test requires `SpeedTest.Run`.

## Verify and measure

`make build` builds the Go tools. `make test` and `make test-race` run the Go checks. The browser SDK and example chat have their own integration tests. See the [release review](docs/review.md), [architecture verification](docs/refactoring.md), [paired transport benchmarks](docs/benchmarks-transports/2026-12-31/modular/README.md) for a 500-participant chat with eight workers, and measurements of [delegation](docs/benchmarks-architecture/README.md) and [role checks](docs/benchmarks-access.md).

## License

Seagull RPC is available under the [Apache License 2.0](LICENSE). See [NOTICE](NOTICE) and [third-party notices](THIRD_PARTY.md).
