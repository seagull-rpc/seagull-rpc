# Building and running worker nodes

[Architecture](architecture.md) · [CLI](../cmd/seagull/README.md) · [rpcgen](../rpcgen/README.md) · [Example chat](https://github.com/v-grabko1999/seagull_example/blob/main/README.md) · [Prior verification](refactoring.md) · [Delegation benchmarks](benchmarks-architecture/README.md)

The unit of placement is a root RPC service. The generated code calls the same application factory method on the server and each worker containing the service. The application supplies the service’s dependencies in each process. Workers change where the next request runs without changing the client API.

## Configuration

The example’s single-server and worker modes use the same `seagull/rpcgen.json`. Paths are relative to the file’s directory.

```json
{
  "library": "github.com/v-grabko1999/seagull-rpc",
  "contracts": "../contracts",
  "service": "../internal/service",
  "generated": "../internal/generated",
  "clientsDir": "../clients/apps",
  "clientServices": {
    "Inbox": "server",
    "Direct": "peer"
  }
}
```

Without `rpc.NewNode` declarations, the server uses `rpc.Registry` directly. It needs no worker credentials, `/nodes` route, reservations, background discovery, or worker startup delay. `rpc.ServerOnly` calls are ordinary Go calls within that process.

To add the three example profiles, import `github.com/v-grabko1999/seagull-rpc/rpc` in the service package and declare markers. Preserve the existing fields, methods, and constructors. Use keyed literals for service structs when adding marker fields.

```go
type ChatNode struct{}
type VideoNode struct{}
type AV struct{}

var (
    _ = rpc.NewNode[ChatNode]("chat")
    _ = rpc.NewNode[VideoNode]("video")
    _ = rpc.NewNode[AV]("chat-video")
)

type Chat struct {
    ChatNode
    AV
    // Existing Chat fields.
}
type Video struct {
    VideoNode
    AV
    // Existing Video fields.
}
```

`rpc.NewNode[AV]("chat-video")` includes services that directly embed `AV` by value. One service can embed several markers. To return the [example](https://github.com/v-grabko1999/seagull_example/blob/main/internal/service/nodes.go) to a single server, remove the three declarations and the unused import, or remove `nodes.go` entirely. Filenames are arbitrary. The profile set is fixed at generation time.

In chat, [Factory.Chat](https://github.com/v-grabko1999/seagull_example/blob/main/internal/service/factory.go) opens application storage, obtains local components, and passes them to its constructor. The generator recognizes the factory method. Its implementation is ordinary Go. `Inbox` and `Direct` declare who may initiate incoming client calls. The generated `dependencies.json` lists factory methods, admission hooks, profiles, and explicit server callbacks.

## Build

Run these commands in the application directory.

```sh
go tool seagull generate
go tool seagull build
./bin/seagull-server
```

`generate` invokes the project’s rpcgen. `build` runs generation before compiling. In the [chat example](https://github.com/v-grabko1999/seagull_example/blob/main/Makefile), `make headless` builds the server and workers without UI, `make server` embeds the PWA, and `make desktop` creates `bin/seagull-desktop`. Chat's `make sql` is only for developers changing SQL queries or the schema. It is an application build step.

| Example executable | RPC roots | Constructor |
| --- | --- | --- |
| `seagull-server` | Accounts, Bookmarks, Chat, Video | `api.NewApplication`, `app.Register` |
| `seagull-node-chat` | Chat | `api.BuildNodeChat` |
| `seagull-node-video` | Video | `api.BuildNodeVideo` |
| `seagull-node-chat-video` | Chat, Video | `api.BuildNodeChatVideo` |

The generator writes a separate `cmd/nodes/<profile>/main.go` for each profile. The combined worker passes `api.BuildNodeChatVideo` to `api.NodePlan`. The generated plan calls `service.NewFactory("chat-video")` and binds optional `NodeFlags`, `Close`, and the connection factory to that instance. The standard client adapter can use `NodeServerKey` when there is no custom `NodeClient`. `managed.Main` receives concrete plan functions, allowing the linker to remove unused constructors. The plan builds the services after parsing flags and verifying the credential.

Add shared defaults to [`seagull/config/`](../config/README.md) before building. Each file matched by `//go:embed` is available in the binary, so keep secrets, keys, and credentials separately. Build again when changing profile membership. Scale instances without rebuilding. Removing a profile deletes recognized, unchanged generated entry points and removes an obsolete executable if it matches the build manifest in `bin/.seagull-build.json`.

## First start and additional instances

This demonstration uses one host for SQLite and issued credentials. Start each terminal in the root of `seagull_example`. The server and `issue-node` locate the trust directory `.seagull/` beside `bin/`, independently of the SQLite location. These commands affect the issuer of the current build. For an independent demo, prepare a separate build and identity using the [server identity guide](../cmd/seagull/README.md#server-key). Start the server in the first terminal and wait for HTTP on `127.0.0.1:8787`.

```sh
make server
bin="$PWD/bin"
mkdir -p -m 700 "$HOME/.local/state/seagull-demo"
cd "$HOME/.local/state/seagull-demo"
"$bin/seagull-server" -db "$PWD/chat.db"
```

The chat is available as soon as the server starts. In the second terminal, issue distinct credentials and start the workers. Issuance uses the same trust directory while the server continues running.

```sh
bin="$PWD/bin"
cd "$HOME/.local/state/seagull-demo"
"$bin/seagull-server" issue-node -profile chat -id chat-1 -out one.node.json
"$bin/seagull-server" issue-node -profile chat -id chat-2 -out two.node.json
"$bin/seagull-server" issue-node -profile chat-video -id av-1 -out av.node.json

url=http://127.0.0.1:8787
"$bin/seagull-node-chat" -server "$url" -config one.node.json -db "$PWD/chat.db" -capacity 8 &
first=$!
"$bin/seagull-node-chat" -server "$url" -config two.node.json -db "$PWD/chat.db" &
second=$!
"$bin/seagull-node-chat-video" -server "$url" -config av.node.json -db "$PWD/chat.db" &
combined=$!
```

To verify that requests return to local execution, stop only the workers launched in this terminal.

```sh
kill -TERM "$first" "$second" "$combined"
wait
```

Reuse a credential for the same worker instance. Paths supplied to `-db`, `-config`, and `-out` are relative to the working directory. The standard public and worker RPC endpoints use the server signer from `.seagull/rpc.key`. For a new demo without either key file, run `go tool seagull key init` before building. Use the original identity for an existing deployment.

### How the channel migrates

Applications create separate [Seagull channel](../channel/seagull/seagull.go) listeners for `/rpc` and `/nodes`, each with its own registry and authentication. Standard clients start on WS or WSS. After authentication, the server compares the advertised capabilities with its priorities and offers an upgrade. To use a different protocol, supply a `channel.Dialer` and `channel.Listener`.

For standard workers, pass `nodeseagull.Server(dir, signer)` to `app.ServeNodes` and `nodeseagull.Pin(seagull.LoadServerKey)` to `IssueNode`. Both helpers come from `github.com/v-grabko1999/seagull-rpc/cluster/nodehost/seagull`. To customize serialization or compression on the client, use `nodeseagull.Client(base, profile, pin, nodehost.ClientOptions{...})` and pass the server’s public key. On the server, call `nodeseagull.Server(dir, signer)(mux)` from `Factory.NodeServer` and update the returned serializer or compressor.

For a custom channel, provide `Channel` in both `Factory.NodeServer` and `Factory.NodeClient`. Pass `nil` as the standard factory to `app.ServeNodes` and issue credentials with `issue-node -custom-channel -profile <profile> -id <instance> -out <file>`. Remove the stock `Factory.NodeServerKey` from the service package if it imports the Seagull adapter through the application’s key loader. The generated custom worker uses `NodeClient` in this mode, with the channel responsible for server trust. The issuer still creates a distinct access secret for each worker. Public `/rpc` has independent channel settings.

| Client | Capabilities | Preferred upgrade |
| --- | --- | --- |
| TypeScript browser with `RTCPeerConnection` | `ws`, `webrtc` | WebRTC DataChannel |
| Go worker or Wails | `ws`, `quic` | QUIC over ICE |
| WebSocket-only client | `ws` | Stays on WebSocket |

Priorities `ws=1`, `webrtc=2`, and `quic=3` determine the upgrade order without measuring latency. The default Go providers advertise interface addresses including loopback without external STUN. If UDP fails, the working WS stays active and the server retries negotiation. Deployments outside the LAN may need explicit ICE configuration.

Each worker has one logical session for all its services and concurrent calls. `-capacity` limits concurrent reservations. During a successful transition, physical channels briefly coexist. New calls use the new route while the old route drains in-flight calls and closes. A permanent backup WebSocket is unnecessary. If all routes are lost, `Worker.Run` starts a new session over WS.

For explicit loopback addresses `127.0.0.1` and `[::1]`, the Go QUIC client limits its local ICE candidates to that loopback interface. DNS names and other IP addresses use normal candidate selection. For direct QUIC to a remote server behind a local WebSocket proxy, use the server’s network address.

The standard `seagull.ServerConfig{Nodes: true, ...}` uses the same migration and priorities as the public listener. Worker QUIC uses `MaxIdleTimeout=4s` and `KeepAlivePeriod=1s`. Detecting a process killed without a close can take time. Before detection the server can return an unknown outcome for a forwarded call. When the session ends, the server logs the worker disconnect and stops assigning requests to it. Client sessions retain the standard client-side timeout settings.

A worker’s `-transport` selects its advertised capabilities. Use `ws`, `webrtc`, or the default `quic`. Inspect `Gateway.Nodes()[id].Transport` for the active route. `SessionID` stays fixed during migration. `TransportEpoch` changes on every cutover, including fallback. See [transport measurements](benchmarks-transports.md).

### Trust and compatibility

- Each worker ID allows one active instance. The issuer’s `node-<id>.json` records the profile and secret digest. The issued file contains the ID, profile, and access secret. A standard credential also contains a snapshot of the public server pin. Workers trust their build’s pin and its validated successors. Editing the public field in a credential cannot change that trust.
- The gateway validates the credential, exact announced service set, identity, `ApplicationVersion`, contract fingerprints, and capacity. Unknown workers and workers with extra or missing services receive no reservations. The `/nodes` registry is separate from public `/rpc`.
- On POSIX systems, keep the issuer directory at mode `0700` and key and credential files at `0600`. Issuance does not overwrite IDs or filenames. An interrupted issue can leave a server record without a delivered credential. Check the issuer state before assigning a new ID. `key rotate` preserves trust. `key reset` requires rebuilding clients and workers. To replace a worker’s secret, issue a replacement and revoke the previous credential.
- Workers run trusted application code. Profiles and contracts restrict RPC routing. A process with direct access to a database file also has its operating-system rights to the file. For multiple hosts, use storage designed for shared access.
- `Worker.Run` reconnects after transient failures and stops on server-key verification failure. The server accepts clients immediately. For incompatible behavior changes that leave DTOs unchanged, bump `service.ApplicationVersion` and update the binaries together.

## Request flow

```mermaid
sequenceDiagram
    participant C as Client
    participant G as Server
    participant N as Chat worker
    participant D as SQLite
    C->>G: Chat.Send
    G->>G: Permission and Member.BeforeRoute
    alt Invalid session
        G-->>C: Reject before reservation
    else No available worker
        G->>D: Local Auth and Room write
        D-->>G: Commit
        G-->>C: Result
    else Worker execution
        G->>N: Request and allowed session fields
        N->>D: Auth.Check through Users
        N->>D: Room.Add transaction checks grant
        D-->>N: Commit
        N-->>G: Result
        G-->>C: Result
    end
    opt A new row is committed
        G->>D: IDs beyond the cursor
        D-->>G: Rows in ascending ID order
        G-->>C: Separate Inbox.Receive event
    end
```

The gateway also validates the target of a virtual call. Each batch item undergoes separate admission and stream admission precedes `ready`. An unauthenticated `Chat.Send` or `Chat.History` consumes no worker capacity. The worker sees the original `r.Caller()`, its direct connection through `r.Endpoint`, and the allowed session snapshot in `r.Session`. Authorized `Session.Set` writes need acknowledgment from the owner. Chat and Video get read-only access to `user` and `membership`.

The gateway normally selects the least busy compatible worker. A nonempty `cluster.Router` key adds affinity for related calls. When the preferred worker lacks capacity, the gateway tries another worker or runs locally. The route key does not grant exclusive ownership of data. Chat uses one room key by default. A benchmark variant uses the authenticated author as the key.

Once dispatched, a request is never automatically retried after a worker disconnect. `cluster.UnknownOutcome` carries status 502 and can be returned after commit. In a stream, `FIN` closes one direction and the final RPC result travels separately. If a worker disconnects during an active upload, the server keeps the response path open to return that error when the client connection is still available.

## Server-only operations

Use `rpc.ServerOnly` on a concrete owner whose operations must run on the server. Declare an interface, a factory method returning the owner, and a matching argument following the context in the service constructor. See the [signature rules](../rpcgen/README.md#server-callbacks) and a [two-consumer example](../rpcgen/integration/testdata/app/service/factory.go).

```go
func (*Factory) Room(context.Context) (*Owner, error) {
    return &Owner{Room: room.NewRoom()}, nil
}
func (f *Factory) Chat(ctx context.Context, r Room) (*Chat, error) {
    f.prepare(ctx, r)
    return NewChat(f.middle, f.state), nil
}
```

The server passes the owner directly. A worker gets `RemoteRoom`. Each adapter call adds one request and one response. The generator reports `SG001` with the profile and root for each such edge, such as `Chat → Room`. Without a remote consumer, the adapter is unnecessary. The example chat uses local application components and shared SQLite, so its normal business operations need no server callbacks.

## Data, events, and failures

Chat opens the same absolute database path from every process on one host. The server migrates SQLite to schema version 5. Workers open with `mode=rw` and check the version, migration state, and required columns. Use `:memory:` for isolated runs only. File-backed SQLite uses WAL, foreign keys, `busy_timeout=5000`, and one open connection per process pool. A combined worker also creates just one pool.

A receipt key combines the author and `OperationID`. A short `BEGIN IMMEDIATE` transaction checks the active grant and returns an existing row or writes a new message. Reusing the same key and normalized text returns the same ID. Different text returns 409. Timing out while waiting to start a write returns 503. Clients can check history and retry with the same operation ID. A cancellation or disconnect after commit leaves the row intact. Other external effects need an application-specific protocol.

A result sent only by the worker would leave a gap between commit and event delivery. Instead, the message row is also the transactional event log. `Registry.AfterSuccess` wakes the local dispatcher. A poll every 100 ms catches missed signals. The dispatcher reads up to 128 rows at a time and enqueues events for active recipients in ascending ID order. RPC results and events can arrive in either order and clients reconcile by ID. Retrying with the same receipt adds no new row.

Chat uses `rpc.NewSessions(512)` so each recipient can queue one burst of 500 events. The default `rpc.Sessions{}` size is 64. Receiver queues and worker capacity are independent. A single event goes out immediately. If several are already queued, the framework sends up to eight per RPC. The recipient processes them in order and acknowledges the group. Full queues, delivery errors, or a missing full acknowledgment within four seconds disconnect that recipient.

On restart, the server starts the event cursor at the current highest ID. Clients reload the most recent 100 messages. The example has no persistent per-subscriber queue, exactly-once delivery across reconnects, or second active gateway. If necessary, design retention for the event log and receipt records separately.

## Migration

Treat this as a guide for manually migrating an existing application.

1. Back up code and data and stop the old processes. Move `clients.json` and `rpcgen.json` from `internal/service/` to `seagull/`. Update relative paths, `cmd/rpcgen`, and build scripts. Remove the `dependencies` and `nodes` sections, including empty sections.
2. Add `service.Factory` with a method for each root. Move resource initialization and shutdown into the application. Keep SQL queries, migration files, and tools alongside the storage implementation. Chat uses `internal/storages/db_sql`. Existing in-memory data needs a separate import.
3. Declare each `rpc.NewNode` profile and embed its marker directly in the selected roots. Create ordinary dependencies within the factory methods. Use an explicit server interface for operations owned only by the server.
4. Pass the factory to `api.NewApplication(ctx, factory)`. Provide `func NewFactory(profile string) *Factory` for profiles. Call `app.Register`, `app.ServeNodes`, and the cleanup functions. Move application flags to `Factory.NodeFlags`. For custom channels and codecs, use `Factory.NodeClient(base, profile string) (nodehost.ClientOptions, error)` and `Factory.NodeServer(mux *http.ServeMux) (nodehost.ServerOptions, error)`. The client supplies a fresh `channel.Dialer` from a factory for each reconnect. The server supplies a `channel.Listener` and can register an HTTP handler through `ServerOptions.Mount`. The channel defines trust, and nodehost verifies worker credentials and profiles. See the [embedded settings loader](https://github.com/v-grabko1999/seagull_example/blob/main/seagull/config.go).
5. Move hand-written client code to `clients/apps/<name>`. Check the API generation rules in `seagull/clients.json`. Remove obsolete clients through `go tool seagull client <name> --remove` and keep any application files you still need.
6. Run `go tool seagull generate`, review `dependencies.json` and each `SG001`, then build clients, server, and workers at the same version. Issue one credential per instance. Generation fixes each profile’s services, and deployment decides the number of running instances.
