# Client application generators

A client template defines a client’s application layout, dependencies, build, and agent instructions. The [rpcgen language driver](../rpcgen/language.go) separately generates RPC types and calls. A new application shell can reuse an existing language driver.

| Generator | Default name | RPC language | Output |
| --- | --- | --- | --- |
| [pwa](https://github.com/seagull-rpc/seagull-app-templates/blob/main/templates/pwa/client.json) | `pwa` | TypeScript | Vue in the browser, an embeddable site, and the Seagull browser client |
| [wails3](https://github.com/seagull-rpc/seagull-app-templates/blob/main/templates/wails3/client.json) | `wails` | Go | A Vue window in Wails 3, a Go RPC connection, and bindings to local Go services |
| [native](native/client.json) | `native` | Go | A typed Go API for your own application |

## Choose clients

From the framework checkout, build the CLI. Keep a matching `seagull-rpc-ts` checkout beside `seagull-rpc` for the browser driver and shared Vue templates. The CLI embeds the standard PWA and Wails templates from [seagull-app-templates](https://github.com/seagull-rpc/seagull-app-templates).

```sh
make cli
./bin/seagull generators
./bin/seagull new ../notes --module example.org/notes --clients pwa,wails3
cd ../notes
go tool seagull service Notes --clients pwa,wails
go tool seagull contract Notes Echo --public
go tool seagull check
make build
```

Both clients embed the public server key from `seagull/server.pub`. Workers verify the same identity and use separate access credentials. A custom generator can call `seagull.ServerPublicKey()` in Go or import `server.pub?raw` in Vite. The server retains `.seagull/rpc.key` with its signed history. Restart the server after a planned rotation. After a reset to an independent identity, rebuild and deploy all clients and workers. See [server key management](../cmd/seagull/README.md#server-key).

`go tool rpcgen -languages` prints the registered drivers as JSON without writing generated files. The CLI checks the result and adds missing registrations when installing a browser shell, while preserving existing registration code. Each driver must be registered in `cmd/rpcgen` even when its module is present in `go.mod`.

When creating a project, `--clients` accepts generator IDs or default names. API rules use the actual client names. For example, `go tool seagull client studio --generator wails3` creates another desktop app named `studio`. To expose a wrapper to it, run `go tool seagull clients Notes.Echo --clients pwa,wails,studio`. Runtime permissions stay on the server.

The standard `pwa` generator uses `cmd/server/web_ui.go` for its server entry point. To add a second browser API when this file is already occupied, run `go tool seagull client web2 --lang typescript` and provide its UI in application code. The TypeScript driver must be registered. Use `go tool seagull client bot --lang go` for a plain Go API. See the [CLI guide](../cmd/seagull/README.md) for `--go-only` and `--api-only`.

The generated browser API accepts an application-created `RpcClient` through `createClient`. In `clients/apps/<name>/src/connection.ts`, instantiate `SeagullChannel` from `@seagull/rpc/seagull` and pass it as `channel`. Wails creates the channel in its Go `connection.go` from `github.com/seagull-rpc/seagull-rpc/channel/seagull`. Transport migration uses the same generated wrappers.

## The two Wails generation steps

1. `go tool seagull generate` produces the network API in `internal/generated/clients/wails/`. The [Go connection code](https://github.com/seagull-rpc/seagull-app-templates/blob/main/templates/wails3/client/connection.go.tmpl) imports it.
2. The [local Home service](https://github.com/seagull-rpc/seagull-app-templates/blob/main/templates/wails3/client/home.go.tmpl) controls the connection and screen state. [Initialization](https://github.com/seagull-rpc/seagull-app-templates/blob/main/templates/wails3/client/application.go.tmpl) registers the service with `application.NewService` and the event type `home:changed` with `application.RegisterEvent[Status]`. The [Make target](https://github.com/seagull-rpc/seagull-app-templates/blob/main/templates/wails3/client/seagull.mk.tmpl) runs `wails3 generate bindings` at the version in `go.mod` with the `wails` build tag. It writes types and functions to `frontend/bindings/`.

`Home.Open` returns a view snapshot. `wails.Bridge` handles the connection and reads current data from `Session.Stats()` and `GetRole`. Go notifies the window only when state changes. Vue subscribes through `Events.On`, discards stale snapshots based on `Revision`, and renders the result. Run `go test ./clients/apps/wails/...` to test the local state without a WebView.

For a new screen, use your own Go service to hold data, validate versions of opened records, and prepare search results or display rows. Return the confirmed model after a write. Report a subsequent refresh error separately so the user can retry just the read.

### Add a local draft preview

Add `clients/apps/wails/preview.go` to the `desktop` package.

```go
package desktop

import "strings"

type Draft struct { Title, Body string }
type Summary struct {
    Heading string
    Words   int
}

func (h *Home) Preview(d Draft) Summary {
    return Summary{Heading: strings.TrimSpace(d.Title), Words: len(strings.Fields(d.Body))}
}
```

After `make wails-bindings`, use the resulting types and functions in `clients/apps/wails/frontend/src/preview.ts`.

```ts
import { Home, type Summary } from '../bindings/example.org/notes/clients/apps/wails'

export async function preview(): Promise<Summary> {
  return await Home.Preview({ Title: ' Draft ', Body: 'Local operation' })
}
```

The example runs locally. For a server operation, call the typed RPC client from the Go method. The WebView imports the generated binding. Wails handles method IDs, serialization, and return values. After changing the Go signature, run `make wails`. For a client named `studio`, use `make studio` or `make studio-bindings`.

The [integration test](https://github.com/seagull-rpc/seagull-rpc-ts/blob/main/test/scaffold.mjs) verifies that adding a local method changes its Wails bindings while leaving the Seagull Go API identical.

## Write a generator

A generator ID is its subdirectory name. The CLI can combine an external catalog with the stock generators. In the `notes` application, create `toolkits/inspector/client.json`.

```json
{
  "name": "inspector",
  "language": "go",
  "description": "Diagnostics utility"
}
```

Add `toolkits/inspector/client/display.go.tmpl`.

```go
package display

func Name() string { return "[[.Name]]" }
```

Add the executable entry point at `toolkits/inspector/command/main.go.tmpl`.

```go
package main

import (
    "fmt"
    "[[.Module]]/clients/apps/[[.Name]]"
)

func main() { fmt.Println(display.Name()) }
```

Create the client and verify it.

```sh
go tool seagull generators --gen-clients ./toolkits
go tool seagull client monitor --generator inspector --gen-clients ./toolkits
go tool seagull clients Notes.Echo --clients pwa,wails,monitor
go tool seagull check
go run ./cmd/monitor
```

The last command prints `monitor`. For a custom build, add `seagull.mk.tmpl` to `client/` using the Wails module as a reference. Check a third-party generator’s origin before running its templates and build commands.

## Module reference

`client.json` requires `name` and `language`. `default` controls selection when `new` has no explicit list. `description` is displayed by the CLI, `usage` is copied into the generated README, and `requires` maps Go modules to versions.

| Input | Destination or meaning |
| --- | --- |
| `client/` | `clients/apps/<name>/` |
| `command/` | `cmd/<name>/`. Framework entry points reserve `server`, `nodes`, and `rpcgen` |
| `server/` | `cmd/server/`, for integrations such as embedding a web application |
| `skill/` | `.agents/skills/seagull-client-<name>/` |
| `frontend.templates` | Directories relative to the driver. Outputs are written to `frontend.to` relative to the client directory |
| `frontend.workspace` | Shared workspace templates for `clients/` and `clients/shared/` |

For an external generator, the selected SDK supplies the paths listed in
`frontend.templates`. If its entire `frontend/pwa` or `frontend/wails3`
directory is absent, the CLI reads that directory from the bundled standard
templates. This also applies when `--driver` points to the SDK root through a
symbolic link. An existing SDK directory takes precedence. A missing requested
subdirectory, a directory with no templates, or an invalid template produces an
error. When the CLI uses a bundled directory, the SDK's `frontend` entry must
be a real directory.

Frontend templates receive `[[.SharedLogo]]`, the path to `clients/shared/assets/logo.svg` relative to `frontend.to`. Checkouts also provide `[[.Driver]]`. Release scaffolds provide `[[.SDKVersion]]` for versioned assets. If you use the stock Vue template, enable `frontend/workspace` or provide your own shared logo at the expected location.

Use plain files ending in `.tmpl`. The suffix is removed from outputs. Go template expressions use `[[` and `]]`. Available values include `.Module`, `.Generator`, `.Name`, and `.Skill`. Frontend templates additionally receive values from `frontend.options`. Shared templates receive `.Module` and do not depend on a particular client. Later scaffolds preserve existing shared edits and report conflicting paths between templates in the same plan.

Include `client/AGENTS.md.tmpl` and `skill/SKILL.md.tmpl` to document connection ownership, binding generation, and verification. `go tool seagull agents` adds missing project-wide instructions. See the [renderer](../internal/clientgen/render.go) and [catalog tests](../internal/clientgen/catalog_test.go) for write boundaries.
