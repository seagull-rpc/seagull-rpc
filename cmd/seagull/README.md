# Seagull CLI

Use `seagull new` to create an application. Inside it, run `go tool seagull` with the application’s `go.mod` and `seagull/rpcgen.json`. The scaffold declares both `seagull` and the project-specific `rpcgen` as Go tools.

## Install from a local checkout

Install Git and the [Go version declared by the module](../../go.mod) or a newer one. Put Go's binary directory on your `PATH`. Run the following commands from the directory containing the migrated framework checkout.

```sh
(cd seagull-rpc && GOWORK=off go install ./cmd/seagull)
seagull generators
seagull new notes --module example.org/notes --framework ./seagull-rpc --go-only
cd notes
go tool seagull check
```

The framework checkout must declare `github.com/seagull-rpc/seagull-rpc` in its `go.mod`. The scaffold records a local replacement. Use `go tool seagull` inside the project to use that same framework checkout. See the [typed client example](../../README.md#call-the-generated-api) for a complete call.

## Browser and desktop clients

Install the CLI as above. For a separate application with a TypeScript client and a Wails desktop app, run the following commands from the same parent directory. Use the SDK checkout that declares the new module path. The CLI embeds the standard client templates. Use a matching SDK checkout for the browser driver and shared Vue workspace.

```sh
git clone --branch main https://github.com/seagull-rpc/seagull-rpc-ts.git
seagull new dashboard --module example.org/dashboard --framework ./seagull-rpc --driver ./seagull-rpc-ts
cd dashboard
go tool seagull service Dashboard --clients pwa,wails
go tool seagull contract Dashboard Status --public
go tool seagull check
make build
```

The default templates are `pwa` and `wails3`. Use `--clients pwa` or `--clients wails3` on `seagull new` to select one. The build uses Node.js 24.15+ and npm. The desktop client also needs the Wails platform libraries. Run `./bin/seagull-server`, then open [the browser application](http://127.0.0.1:8787/) or start `./bin/seagull-desktop` in a second terminal.

`--driver` accepts a path to an existing SDK checkout. The CLI records relative paths, so keep the SDK available at the same relative location on each machine that builds the project. A Go-only project needs no SDK checkout.

## Build from source

Run the following commands from the `seagull-rpc` checkout. Go alone is sufficient for `--go-only`, which creates the `native` API without Node.js, npm, sqlc, or a database. For local browser and Wails development, keep the `seagull-rpc-ts` checkout beside `seagull-rpc`.

```sh
go build -o bin/seagull ./cmd/seagull
./bin/seagull new ../notes --module example.org/notes --framework . --go-only
cd ../notes
go tool seagull service Notes --clients native
go tool seagull contract Notes Echo --public
go tool seagull generate
go tool seagull check
go tool seagull build
./bin/seagull-server
```

Local checkouts selected by the CLI or supplied through `--framework` and `--driver` use relative Go module replacements when applicable. Keep their relative layout if you move the application. With `--api-only`, the default scaffold generates the TypeScript API for the browser and the Go API for Wails without their UI shells or npm packages. Use `--clients pwa,wails3` for the full scaffold. When assigning services to clients, use their generated names `pwa,wails`. `make pwa` builds and embeds the web application using the `pwa` build tag. `make wails` builds the desktop app. `make pwa-ui` builds the frontend using the existing generated API. Run `make generate` whenever that API needs updating.

## Commands

| Command | Effect |
| --- | --- |
| `go tool seagull generate` | Run the project’s `go tool rpcgen -config seagull/rpcgen.json` |
| `go tool seagull build` | Regenerate the API, then build the server and each worker profile |
| `go tool seagull generators` | List available [client scaffold modules](../../gen-clients/README.md) |
| `go tool seagull client studio --generator wails3` | Add a client, its entry point, instructions, and agent skill |
| `go tool seagull key init` | Create the first local identity when both files are absent |
| `go tool seagull key rotate` | Rotate the server key with signed continuity. Restart the server afterward |
| `go tool seagull key reset` | Create a new identity. Rebuild the server, clients, and workers afterward |
| `go tool rpcgen -languages` | Print the generator’s registered languages as JSON |
| `go tool seagull agents` | Add missing project instructions and skills |
| `go tool seagull check` | Regenerate the API and run `go test ./...` |
| `go tool seagull service Notes --clients native` | Scaffold the `Notes` service, its factory method, and an API generation rule |
| `go tool seagull contract Notes Publish --roles editor,admin` | Add an `rpc.Protected` contract that accepts either role |
| `go tool seagull contract Notes Echo --public` | Add a public contract and handler. For custom authorization, use `--guard Name` |

The CLI runs nested Go commands with `GOWORK=off`. Dependencies must resolve from the application’s `go.mod`. Use the Make targets to install frontend dependencies and build UI assets.

## Server key

`seagull new` creates an Ed25519 server identity. The TypeScript browser client, Wails, and standard workers verify that identity. Each worker credential is a separate access secret.

| File | Purpose |
| --- | --- |
| `seagull/server.pub` | Initial public key in Base64, embedded at build time. Commit it to Git |
| `.seagull/rpc.key` | Private signing key and signed rotation history, used by the server and credential issuer. On Unix, the directory mode is `0700` and the file mode is `0600` |
| `*.node.json` and the server’s worker record | Credential and authorization record for a worker instance. Keep these secrets out of Git |

For the standard channel, the server and `issue-node` use `seagull.LoadServerKey()` to verify the deployed signing material and its history against the embedded public key. A worker uses the public key returned by `service.Factory.NodeServerKey()`, which delegates to `seagull.ServerPublicKey()`.

For a custom worker channel supplied through `Factory.NodeServer` and `Factory.NodeClient`, use `issue-node -custom-channel`. A worker still needs its individual credential. Server trust comes from the custom channel’s implementation.

For `bin/seagull-server`, place `.seagull/` beside `bin/`. Run `go run ./cmd/server` from the project root. Keep a protected backup of the complete private file and its history. In your own Go client, call `seagull.ServerPublicKey()`, then configure `seagull.ClientConfig{KeyID: "local", SignPub: pub}` on the standard channel.

To rotate the current identity, run this command from the project root.

```sh
go tool seagull key rotate
```

Restart the server and commit the updated `seagull/server.pub`. Existing clients and workers verify the signed transitions on reconnect. Keep the new private file and its full history. Worker credentials stay valid.

For an independent deployment or a trust reset, run `go tool seagull key reset`, then rebuild and deploy the server, every client, and all workers. Old builds cannot verify a new independent identity. Decide separately whether to revoke worker credentials. Ordinary generation, checks, builds, and restarts use the existing identity.

## Client code and builds

Executable entry points stay in `cmd/`. Client code lives in `clients/apps/<name>/`. Import shared Vue components, icons, and public data through `@app/shared`. The npm workspace starts at `clients/package.json`.

- For a TypeScript client, change the contract, run `make generate`, and import `src/generated/api.gen.ts` from application code.
- In Wails, `make generate` updates the Go RPC API. The [Home example](https://github.com/seagull-rpc/seagull-app-templates/blob/main/templates/wails3/client/home.go.tmpl) is a local Go service that stores state and notifies the window. Keep workflows, search, and data preparation in Go. Run `make wails-bindings` to generate the functions and types that Vue imports from `frontend/bindings/`. `make wails` runs the full sequence.
- For a client named `studio` from `wails3`, use `make studio-bindings` and `make studio`.

On the first build or after dependency changes, run `make build`. The stock UI templates install npm dependencies for the selected client and the shared workspace. Commit `clients/package-lock.json`, then use `make build NPM_DEPS=ci` or `make pwa NPM_DEPS=ci` to enforce the lockfile.

A local SDK checkout supplies the TypeScript sources directly. The generated Vite and TypeScript configuration resolves `@seagull/rpc` from that checkout.

`go tool seagull module notes` creates a plain Go package. From `(*Factory).Notes` in `internal/service/notes.go`, pass the result of `notes.New()` to the service constructor. The application owns storage, configuration, and shutdown order. [Factories](../../rpcgen/README.md) can implement `Close() error` and `NodeFlags(*flag.FlagSet)`. To embed INI or JSON from [`seagull/config/`](../../config/README.md), use `seagull.Load[T]`.

```sh
go tool seagull client bot --lang go
go tool seagull clients Notes --clients native,bot
go tool seagull clients Notes.Echo --clients bot
go tool seagull clients Notes.Echo --clients none
go tool seagull clients Notes.Echo --clients inherit
go tool seagull client bot --remove
```

This sequence works in a Go-only application. For `--lang javascript` or `--lang typescript`, register the driver in `cmd/rpcgen`. Use `go tool rpcgen -languages` to see which drivers are registered without writing outputs. When installing a browser shell, the CLI checks this list and adds missing registration while preserving application code.

`seagull/clients.json` controls API generation. Method rules take precedence over service rules. `none` creates an explicit empty list and `inherit` restores the service rule. The server authorizes RPC calls independently.

`--remove` removes the client from every list, preserves explicit empty rules, and removes unchanged generated files identified by their hash and header. The client’s hand-written code stays in place. If it imports the removed API, archive or update it as part of removing the client.

## Configure compression

A new project's `seagull/config/app.json` contains two independent sections.

```json
{
  "compression": { "mode": "zstd" },
  "node_compression": { "mode": "off" }
}
```

Client sessions use Zstandard without a dictionary by default. Worker sessions start with compression disabled. Each omitted section keeps its own default. Both accept `off`, `zstd`, or `zstd-dict`. To enable a dictionary just for clients, put the file in `seagull/config/` and use `"compression": {"mode": "zstd-dict", "dictionary": "chat.dict"}`. Rebuild after changing embedded settings. See [compression negotiation and client settings](../../protocol/README.md).

## Add a Notes worker

In `internal/service/notes.go`, import `github.com/seagull-rpc/seagull-rpc/rpc`. Declare a profile marker and embed it directly in the existing service.

```go
type NotesNode struct{}

var _ = rpc.NewNode[NotesNode]("notes")

type Notes struct{ NotesNode }
```

Run `go tool seagull build`. The CLI reads the generated profiles from `internal/generated/dependencies.json` and creates `bin/seagull-node-notes`. The worker calls `service.NewFactory("notes")`. Existing applications need `func NewFactory(profile string) *Factory` to use worker profiles. The server calls the factory with an empty string. A new profile requires a server rebuild. Additional instances of an existing profile can join a running server.

Embed the same marker in several services to run them together. Embed several markers in a service to include it in several profiles. To return to a single server, remove the `NewNode` declarations and unused imports. Remove any legacy `nodes` section from `rpcgen.json`, including an empty one.

Start the new server in one terminal.

```sh
./bin/seagull-server
```

From the same directory in another terminal, issue a credential and start the worker.

```sh
./bin/seagull-server issue-node -profile notes -id notes-1 -out notes-1.node.json
./bin/seagull-node-notes -server http://127.0.0.1:8787 \
    -config notes-1.node.json -capacity 8
```

| Program | Options |
| --- | --- |
| `seagull-server` | `-addr` defaults to `127.0.0.1:8787` |
| `seagull-server issue-node` | Requires `-profile`, `-id`, and `-out`. `-dir` sets the issuer directory and defaults to `.seagull` beside `bin/` |
| `seagull-node-<profile>` | `-server` defaults to `http://127.0.0.1:8787`, `-config` to `<profile>.json`, and `-capacity` to 8 in the range 1–1024. `-transport` accepts `quic` (default), `webrtc`, or `ws` |

Worker IDs accept 1–64 ASCII letters, digits, underscores, or hyphens. Give each concurrently running instance a separate credential. Keep credentials and private server files out of version control. Keep the private signing key on the server. The [worker guide](../../docs/distribution.md#first-start-and-additional-instances) shows two instances of one profile.

Clients and workers start on WebSocket. The server [offers an upgrade](../../docs/distribution.md#how-the-channel-migrates) to QUIC for workers and Wails, or WebRTC for browsers. Use `-transport ws` for WebSocket alone or `-transport webrtc` to try WebRTC from a worker.

## Diagnose a failed build

- `legacy nodes configuration` indicates that node membership must move to `rpc.NewNode` and embedded markers. Remove the `nodes` section from `rpcgen.json`.
- `legacy dependencies/placement configuration` points to the [configuration migration](../../docs/distribution.md#migration).
- `SG001` reports a private callback. Inspect the named profile, implementation, and adapter in `internal/generated/dependencies.json`. The [generator reference](../../rpcgen/README.md#server-callbacks) explains the diagnostic.
- If generation fails after `service` or `contract`, the CLI removes its new files and restores the previous client list. It checks content before rollback to preserve concurrent edits.
- `rpcgen` checks its outputs against `internal/generated/.rpcgen-files.json` before regeneration. For a conflict, keep your edited version and compare the files. See [regeneration](../../rpcgen/README.md#regeneration) for migration from previously generated files.
- If a manually created entry point or binary already uses an output path, resolve the collision first. The CLI tracks its binaries in `bin/.seagull-build.json`. Run the build again after removing or renaming a worker profile.
- The server and all worker profiles compile in a temporary directory under `bin`. A compile failure preserves the previous binaries. Publication replaces successful builds one at a time and records planned hashes before replacement. A resumed build recognizes both the old and planned versions and preserves unknown edits. Verify the complete binary set after an interrupted deployment because publication can stop between files.
- A build without worker profiles rejects `issue-node`. Check a failed worker’s credential, profile, permissions, shared data path, and application version. The server can continue running while one worker fails to join.
