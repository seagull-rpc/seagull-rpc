# Seagull RPC architecture

This document defines the framework’s responsibilities and application boundaries. Update it alongside changes to those boundaries. See the [README](../README.md) to get started and the [roadmap](../TODO.md) for planned work.

## Deployment modes

The server can execute every registered service locally. The service package declares additional worker binaries with [`rpc.NewNode`](distribution.md#configuration). Active connections determine which worker can take the next request. Public clients connect to the server address in either deployment.

1. **Single server.** Without `rpc.NewNode`, the generator registers services in a standard `rpc.Registry`. The server needs no gateway, worker routes or credentials, discovery, or waiting period.
2. **Server with worker profiles.** The same server adds a gateway and a private `/nodes` endpoint. Each worker opens its own connection and announces its compiled services. The server handles clients immediately, even before any worker credentials are issued.
3. **Peer-to-peer applications** are future work. The current RPC already supports authorized calls between clients of one server.

In the [chat example](https://github.com/v-grabko1999/seagull_example/blob/main/internal/service/nodes.go), `var _ = rpc.NewNode[AV]("chat-video")` binds the profile to the empty type `AV`. Chat and Video embed `AV` directly and can also be built separately using their own markers. The generator resolves exact Go types before compilation. Markers determine which services a binary includes. Runtime connections determine how many instances are available.

`go tool seagull build` regenerates the API and builds `bin/seagull-server` and `bin/seagull-node-<profile>` for every profile. Run `./bin/seagull-server` in both modes. The [CLI reference](../cmd/seagull/README.md) describes how to issue credentials while the server is running.

## From contracts to data

| Component | Responsibility |
| --- | --- |
| Contract | DTOs, composed checks, middleware, and helpers. Preparation precedes validation, which precedes middleware |
| Service | The placement unit, including ordinary dependencies. Constructors assemble private dependencies and handlers delegate to application components |
| Application component | Business logic and its data model. Constructors explicitly name dependencies |
| Application storage | Optional implementation of a component’s storage operations. The application owns transactions, formats, opening, migration, and cleanup |
| Application server | Startup, HTTP, sessions, service registration, and event delivery. Business operations go through services |
| Client | Workflows and state under `clients/apps/<name>`, using its own generated API |
| rpcgen | Typed server bindings, access policy, client wrappers, application composition, profile entry points, and `rpc.ServerOnly` adapters |
| Registry | Typed handlers. Private worker calls use a separate registry |
| Gateway | Worker selection for eligible services, worker inventory, and access to private dependencies |
| Worker | Whole services using the same generated server handlers as the single-process build |
| Channel driver | One logical session, protection, routing, cancellation, independent streams, and close |
| Language driver | Runtime client library, API generation, and client-side preparation strategy |

### Dependency direction

A Wails window receives data through Go bindings and events. A browser application uses the TypeScript client directly. Both use the typed API and RPC to reach server handlers, services, and application components. A component declares the storage operations it needs. A storage implementation can import domain types. For example, [Room](https://github.com/v-grabko1999/seagull_example/blob/main/internal/modules/room/room.go) accepts `room.Store`, and the [SQLite implementation](https://github.com/v-grabko1999/seagull_example/blob/main/internal/storages/db_sql/room.go) owns the queries.

`cmd/server` can embed browser assets with the `pwa` tag. The server accepts an `http.Handler`. Server and cluster tests use a [dedicated client](https://github.com/v-grabko1999/seagull_example/blob/main/test/testkit/client.go). The [framework dependency checks](../internal/architecture/boundaries_test.go) and [application checks](https://github.com/v-grabko1999/seagull_example/blob/main/test/architecture/boundaries_test.go) cover these boundaries.

## Execution

Go executes client-side steps locally. Wails exposes selected local Go actions to its window. For JavaScript and TypeScript, the virtual layer runs required Go preparation steps on the public server. `clients.json` selects generated wrappers. The runtime checks permissions on each request.

The session owner checks `Permission`, including the target of a virtual call, decodes the request, and runs declared `BeforeRoute` hooks with local authority. Rejected requests consume no worker capacity. After admission and a fresh check of the context and permissions, the gateway chooses an executor. That executor runs Prepare, Validate, Middleware, and ServerMiddleware once. For an expected access denial reported through `rpc.IsAccessDenied`, the generator preserves the precedence of pure Prepare and Validate. Admission infrastructure failures return immediately. Batch items use the same dispatcher as individual calls. Stream admission finishes before ready. Peer calls also require `AllowPeer` and the receiving session’s policy.

The client and server share a logical session across transport changes. A worker control connection has its own identity. Forwarded calls carry request metadata and a snapshot of explicitly allowed session keys. Writes to allowed keys go through the owner and require acknowledgment from the client replica. `Caller` identifies the original caller. `Endpoint` identifies the direct connection.

`client.New` and `server.New` use the public `channel.Dialer` and `channel.Listener` contracts. Their `Conn` carries bidirectional messages, streams, and cancellation. `Session.Stats()` reports channel state. `Open` exposes `Session.Controls` so drivers can register private controls with `channel.BindControl`. Ordinary RPC cannot call reserved controls. The standard channel starts with WebSocket and can [migrate](distribution.md#how-the-channel-migrates) to WebRTC or QUIC while keeping the endpoint, worker registration, and reservations. Custom channels supply their own transport and trust. Gateway placement works independently of the channel’s route.

## Worker placement

The gateway retains the local handler. Generated servers use `Gateway.ControlExact` to check that each authenticated worker ID is unique, that its declared service set matches its profile, and that capacity is between 1 and 1024. It checks application versions and contract fingerprints. These cover method names, field types, tags, stream modes, and signatures of explicitly bound private dependencies. Bump the application version for incompatible middleware or private dependency behavior as well.

The scheduler chooses the least busy available worker and breaks ties in favor of the least recently selected. The server handles the request locally if no worker has capacity. A disconnect removes the worker from the pool. Once dispatched, an operation with an unknown result is never retried automatically. The application owns idempotency.

With `Gateway.RegisterRouted`, the router returns an optional affinity key. It receives the decoded request before server validation, so handle untrusted inputs and keep this callback free of side effects. A nonempty key ranks workers by a hash of the service, key, and worker ID. Under stable membership and sufficient capacity, the same key goes to the same worker. Full or disconnected workers yield to the next candidate. When all candidates are exhausted, execution stays local. Affinity can improve cache reuse and still permits concurrent calls and multiple owners of application data.

Durable data belongs to a server component or coordinated application storage. Service placement does not move memory or databases. Private callbacks are valid only within the originating request and authenticated worker connection. Workers are trusted to run service code and receive only their explicitly allowed operations and session data. One active public server owns the sessions. Distributed execution does not provide automatic recovery after that server is lost.

## Service composition and RPC boundaries

`api.NewApplication(ctx, factory)` builds the server. A profile builder such as `api.BuildNodeChat(ctx, factory)` invokes only the factory methods for that profile. Each startup gets a fresh `*service.Factory` from `service.NewFactory(profile)`. The server template uses an empty profile. The [application factory](https://github.com/v-grabko1999/seagull_example/blob/main/internal/service/factory.go) owns constructors, shared and distinct resources, worker flags, and cleanup. Generated code calls the optional `Factory.Close() error` once, including on partial startup failure. The application can [embed INI or JSON](../config/README.md) for common settings.

Gateway placement happens once for the root RPC. `Chat.Send → Auth.Check → Users.Active → Storage` then runs as local Go calls. Private dependencies remain private and the availability of another worker does not affect those calls. In a combined profile, Chat and Video share one Users object and one database pool.

```mermaid
flowchart LR
    C["Client"] --> S["Server · Permission and BeforeRoute"]
    S --> G{"Compatible worker with capacity?"}
    G -->|No| L["Server · Chat and its dependencies"]
    G -->|Yes| N["Worker · Chat and its dependencies"]
    L --> D[("Shared SQLite file")]
    N --> D
    N -. "rpc.ServerOnly only" .-> P["Private handler on the owner"]
```

A factory method can explicitly take a private callback interface. Another method on that factory supplies the server implementation and embeds `rpc.ServerOnly`. The worker gets a typed adapter. The owner verifies the active request token, authenticated connection, root, and private method for each callback. Client registries exclude those methods. A local server call uses the direct implementation.

One unary RPC without events takes two network transmissions on a single server and four with a worker. Each `ServerOnly` callback adds two. Local steps add no network traffic. The [test](../cluster/local_tree_test.go) checks spans against counters at depths 1, 2, 5, 10, 20, and 50.

### State ownership

Every process owns its own maps, locks, and caches. The application chooses which data needs a private server component, local caching, or coordinated external storage. It also manages transactions and deduplication. The example uses a single local SQLite database with WAL and separate per-process pools. The server applies migrations, and workers check the ready schema. This deployment is designed for one host.

## Server identity and worker credentials

The standard builds for the server, TypeScript browser client, Wails, and workers use `seagull/server.pub`. The two server endpoints typically share the signer and have separate registries and authentication rules. A custom worker channel implements its own trust policy.

The generator passes `NodePlan` to [`managed.Main`](../cluster/nodehost/managed). The plan binds specific factory methods and the profile builder. [Nodehost](../cluster/nodehost) handles credentials and worker lifecycle. The [Seagull adapter](../cluster/nodehost/seagull) or the application channel owns channel setup and server verification. The default listener uses `nodeseagull.Server(dir, &signer)` and the issuer uses `nodeseagull.Pin(seagull.LoadServerKey)`. Server pins and worker access secrets are checked independently.

The [rotation protocol](protocol.md#signing-key-rotation) applies to new connections and auxiliary channels. A planned rotation preserves trust through signed transitions. Reset starts a new trust history and requires new builds. Connection keys, user permissions, and worker credentials have their own lifecycles.

## Session authorization and recovery

### Authorization boundaries

1. `seagull/clients.json` defines generated API coverage. Wails generates the RPC API in Go, then exposes local bindings for registered Go services. The server enforces authorization regardless of client types or visible buttons.
2. `server.Config.Authorize` sets connection permissions. `rpc.AllowOnly` permits named methods or services. `rpc.DenyOnly` rejects the listed operations. A zero `rpc.Permission` denies every method. A `nil` permission leaves the other policies active without an extra connection limit.
3. Sessions start at `DefaultRole` or `guest`. The session owner assigns the authenticated account and role with `SetIdentity`. `SetRole` changes the role and `ResetRole` restores its initial value. `GetRole()` reads the role synchronized in the protected session store. Workers receive the current role in the request context. Route changes preserve it.
4. `RequireRoles` defines service and method roles. An exact method rule overrides the service rule for this check. Connection restrictions still apply. The application checks record ownership and reevaluates permission before critical writes.

On the session owner, `Request.WithIdentity` holds the verified ID and role for the transaction. `Session.Reset` blocks new protected writes, waits for active ones, and ends the session after its response. Use `Session.ResetAfter` to revoke a saved ticket within the same transition. The standard client creates a replacement session through `Reconnect`. In Go, `Session.Done()` signals that session’s end and `Client.Disconnected()` reports loss of the connection. When a worker holds a session copy, the state owner protects the transaction.

The [auth package](../auth/README.md) uses the Seagull session and application storage. The chat example demonstrates [connection permissions](https://github.com/v-grabko1999/seagull_example/blob/main/internal/server/server.go) and [assigning an identity and role after sign-in](https://github.com/v-grabko1999/seagull_example/blob/main/internal/service/sessions.go).

### Remembered sign-in in the example chat

Session data ends with the session. Transport tickets, worker credentials, private call identifiers, and remembered sign-in records each have a separate lifetime. The application implements sign-in recovery.

Accounts verifies passwords through Users. SQLite stores the digest of a random sign-in ticket, its owner, and an expiration of up to 30 days. `Member.BeforeRoute` checks that the admission grant belongs to a live session. Chat and Video receive only `user` and `membership`. The latter identifies a short-lived grant that cannot resume sign-in. The private `Auth.Check` reads that grant locally through Users. The message transaction checks it again before writing.

Sign-out removes the ticket and associated grants. On disconnect, the server attempts immediate grant removal. An unrenewed grant expires within four seconds and temporary grants are removed at server startup. Revocation before the check under the write lock prevents publication. A committed record remains stored. Reads already in progress can finish. Video rechecks permission before each new block.

Wails stores the ticket in Go outside the window. The chat web client passes the ticket to `/auth/save`, then the browser keeps it in an HttpOnly cookie. `/auth/restore` exchanges the cookie for a one-time code valid for up to a minute. Both clients call `Accounts.Resume` on a new session. The server checks SQLite again. Closing a window preserves sign-in. Signing out removes one ticket and closes other sessions using it. Revoking all sign-ins deletes all tickets for the user and closes their remaining sessions.

## Streams and events

A one-way stream carries data from its initiator. On a duplex stream each side can finish writing independently. The gateway bridges the two streams of a forwarded call and returns the final RPC result. A half-close leaves the opposite direction active. The application must reopen an interrupted stream.

The [chat player](https://github.com/v-grabko1999/seagull_example/blob/main/internal/service/video.go) opens a separate `Video.Play` for each viewer. Each viewer calls `CloseWrite` and continues reading. The final result contains the byte count. The application owns MP4 fragmentation, pacing, and access. Other calls and history export can proceed during playback.

Committed messages are the chat’s event log. `Registry.AfterSuccess` wakes the [dispatcher](https://github.com/v-grabko1999/seagull_example/blob/main/internal/service/events.go), which uses the publisher supplied by the server. If a worker disconnects after committing but before returning the response, polling still finds the row by its monotonic ID. The usual path needs no extra callback to publish events. An RPC response, application event, session update, and stream buffer have different delivery guarantees.

Broadcast keeps recipient order within each session. The zero value of `rpc.Sessions` holds 64 events per session in addition to the active group. Chat uses `rpc.NewSessions(512)` for bursts from 500 participants. Queue entries point to a shared immutable event. An isolated event is sent immediately. When events accumulate, up to eight travel in `Seagull.Batch` with `OrderedEvents: true`. Go and TypeScript dispatch the batch sequentially until the first error. The server compares `Delivered` with the batch size before proceeding. Overflow, acknowledgment failure, or a four-second timeout closes the session. Replay belongs to the application. Chat reloads visible history after sign-in.

## Find the implementation

| Topic | Source |
| --- | --- |
| Method binding and request preparation | [rpcgen](../rpcgen/generate.go), [virtual](../virtual), [BindForward](../rpc/forward.go) |
| Placement and contract agreement | [Gateway](../cluster/gateway.go), [Worker](../cluster/worker.go), [catalog](../cluster/catalog.go) |
| Private callbacks | [Generation](../rpcgen/dependencies.go), [authorization](../cluster/dependency.go) |
| Session and stream ownership | [Session](../rpc/session.go), [forwarding](../rpc/placement.go), [Stream](../rpc/stream.go) |
| Integration boundaries | [Gateway test](../cluster/gateway_test.go), [chat](https://github.com/v-grabko1999/seagull_example/blob/main/README.md) |

## Tracing and dependency reports

The Go client creates or continues spans for `CallContext` and stream opening. Normal requests, batches, and stream opening can carry W3C `traceparent` and `tracestate`. The server, `seagull.admission`, dependencies, and remote workers contribute to the same trace. Attributes such as `seagull.execution`, `seagull.node`, and `seagull.local_reason` record the decision without including payloads or credentials. Without browser trace context, the trace starts at the server. `dev.Start` and `dev.Export` create context-scoped OpenTelemetry providers. The loopback panel shows nested spans, deferred broadcast links, and locally measured stage durations. For another implementation, use `telemetry.WithProvider` with a custom `telemetry.Provider`. With no provider, telemetry is a no-op. The dev runtime leaves the global OpenTelemetry provider alone. [Inspect a call in the local admin panel](../README.md#observe-a-call)

Go wrappers keep methods such as `History(q, out)` and add `HistoryContext(ctx, q, out)`. The context reaches client middleware and RPC. The earliest of the call deadline, ten-second limit, or connection close applies. A channel with `CancelRPC` communicates the remaining budget and cancellation. Private callbacks observe the shorter of the owner and dependency deadlines. Handlers should check `r.Done()`. Cancellation cannot undo a committed write. See the [wire protocol](protocol.md).

`go tool seagull generate` writes `internal/generated/dependencies.json`. `services[]` lists factory methods and admission. `nodes[]` lists selected services and explicit `serverOnly` callbacks, which emit `SG001`. Private application dependencies stay in source. `Gateway.Nodes()` and traces show where calls actually execute. See [transport and storage measurements](benchmarks-locality.md) and [earlier results](benchmarks.md).
