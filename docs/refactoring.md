# Architecture verification for Seagull and the example chat

> Historical report from December 29, 2026. The results and conclusions belong to the tested snapshots. Earlier interoperability tests do not establish compatibility with the [current wire protocol](protocol.md). The package map and command examples point to the current layout.

[Architecture](architecture.md) · [Migration](distribution.md#migration) · [Measurements](benchmarks-architecture/README.md) · [Example chat](https://github.com/v-grabko1999/seagull_example/blob/main/README.md)

`rpc.NewNode` defines worker profiles. Applications compose and close services, and clients use their own generated APIs. The framework owns RPC, admission, worker placement, and lifecycle.

## Changes and verification

| Baseline issue | Change | Historical verification |
| --- | --- | --- |
| Wails owned a shared `internal/client` used by system tests | Private logic moved to [Wails](https://github.com/v-grabko1999/seagull_example/tree/main/clients/apps/wails/internal/client). [Integration](https://github.com/v-grabko1999/seagull_example/tree/main/test/integration) and [Transcript tests](https://github.com/v-grabko1999/seagull_example/blob/main/clients/apps/transcript/transcript_test.go) use [testkit](https://github.com/v-grabko1999/seagull_example/tree/main/test/testkit). [Transcript](https://github.com/v-grabko1999/seagull_example/blob/main/clients/apps/transcript/src/main.mjs) imports its own JavaScript API | Import boundaries, client startup, and sending a repeated identifier from Wails |
| The server called Room and Identity directly | [Chat.Watch](https://github.com/v-grabko1999/seagull_example/blob/main/internal/service/events.go) advances a cursor after commit and the [server](https://github.com/v-grabko1999/seagull_example/blob/main/internal/server/server.go) delivers events through Sessions | Crash after commit, duplicate prevention, reads on another worker |
| Domain code knew about HTTP, RPC sessions, and transport close | [Identity](https://github.com/v-grabko1999/seagull_example/tree/main/internal/modules/identity) manages tickets, [service code](https://github.com/v-grabko1999/seagull_example/blob/main/internal/service/sessions.go) manages sessions and grants, and [HTTP](https://github.com/v-grabko1999/seagull_example/blob/main/internal/server/device.go) handles cookies | Single-use codes, replay, revocation, TLS, Origin, session ownership, and disconnect while the writer is busy |
| The SDK and stock scaffold carried shared SQL code and required a database path | Transactions, migrations, and sqlc queries moved to the example’s [db_sql](https://github.com/v-grabko1999/seagull_example/tree/main/internal/storages/db_sql) package. The application owns `make sql` | Go-only CLI without CGO, SQLite, or npm. See [SDK boundaries](../internal/architecture/boundaries_test.go) |
| Services and domain types read SQLite errors and representations | Components declare their own interfaces and errors. The SQLite transaction validates the grant, checks idempotency, and writes | Body conflicts, concurrent retries, cancellation, busy storage, multiple processes, and an earlier database file |
| The generator inferred dependencies from constructor names and paths | [service.Factory](https://github.com/v-grabko1999/seagull_example/blob/main/internal/service/factory.go) now constructs roots. The application owns dependencies and close order | [Several stores](https://github.com/v-grabko1999/seagull_example/tree/main/test/scaffold), [composition failures](../rpcgen/integration/composition_test.go), and process isolation |
| Generator configuration lived with services | `seagull/clients.json` and `seagull/rpcgen.json` configure generation. `seagull/config/` is embedded application data | [Real binaries after removal of their configuration source directory](../cmd/seagull/embedded_test.go) |
| The server depended on a PWA | The server accepts an optional `http.Handler`. The `pwa` tag embeds the UI | Headless build, HTTP 404, embedded PWA in Chrome, and separate Wails build |
| Regeneration and client removal could collide with manual files | Relative paths and SHA-256 hashes record ownership. The generator validates outputs and removes recognized, unchanged files | Identical generation, protection of neighboring files and edits, and preservation of explicit empty method rules |

## Package map

| Path | Responsibility |
| --- | --- |
| [`cmd/seagull`](../cmd/seagull) | CLI and scaffold |
| [`channel`](../channel) and [`channel/seagull`](../channel/seagull) | Public logical channel contract and standard carrier migration and trust |
| [`client`](../client), [`server`](../server), and [`rpc`](../rpc) | Sessions and bidirectional calls |
| [`cluster/nodehost`](../cluster/nodehost), [`managed`](../cluster/nodehost/managed), and [`seagull`](../cluster/nodehost/seagull) | Worker credentials and lifecycle, managed command, and standard transport adapter |
| [`serialization`](../serialization), [`serialization/messagepack`](../serialization/messagepack), and [`compression`](../compression) | Format interfaces, standard MessagePack serializer, and compression interface |
| [`telemetry`](../telemetry) and [`dev`](../dev) | Instrumentation interfaces, optional collection, and loopback diagnostics |
| [`internal/seagull`](../internal/seagull) | Internal mechanisms of the standard channel |
| [`config`](../config) and [`rpcgen`](../rpcgen) | Typed INI and JSON loading, and generation of APIs, roots, and profiles |
| [SDK `driver`](https://github.com/v-grabko1999/seagull-rpc-ts/tree/main/driver), [`src`](https://github.com/v-grabko1999/seagull-rpc-ts/tree/main/src), and [`frontend`](https://github.com/v-grabko1999/seagull-rpc-ts/tree/main/frontend) | TypeScript and JavaScript generation, browser and Node.js clients, and PWA and WebView templates |
| Example `clients/apps/` | Wails Go client and Vue bridge, PWA TypeScript connection, and Transcript JavaScript exporter |
| Example `cmd/server/`, `internal/server/`, and `internal/service/` | Entrypoints, HTTP and delivery, RPC methods, authorization, and factory |
| Example `contracts/` and `seagull/` | DTOs, admission, generator rules, configuration loader, and chat settings |
| Example `internal/modules/` and `internal/storages/db_sql/` | Users, identity, room, bookmarks, video, and SQLite implementation |
| Example `internal/generated/`, `cmd/nodes/`, and `test/` | Generated APIs, steps, assembly and worker entrypoints, architecture, integration, benchmarks, scaffold, and test helpers |

The historical chat server called `api.NewApplication(ctx, service.WithDatabase("", path))`. The `chat-video` worker uses the factory returned by `service.NewFactory("chat-video")` and builds both roots through `api.BuildNodeChatVideo(ctx, factory)`. Factory methods initialize what each process needs.

The factory excerpt shows how `f.open` shares a process-local pool and Users instance. The server may migrate storage. Workers open the prepared database. Room is created on the first `f.messages()` call, so a Video-only profile never needs it. `rpcframework` aliases `github.com/v-grabko1999/seagull-rpc`. The generator provides telemetry and a logger from the service context.

```go
func (f *Factory) Chat(ctx context.Context, telemetry rpcframework.Telemetry, logger rpcframework.Logger) (*Chat, error) {
    if err := f.open(ctx); err != nil {
        return nil, err
    }
    return NewChat(f.messages(), NewAuth(f.users), f.users, telemetry, logger), nil
}

func (f *Factory) Video(ctx context.Context) (*Video, error) {
    if err := f.open(ctx); err != nil {
        return nil, err
    }
    return NewVideo(NewAuth(f.users), video.New()), nil
}
```

For two independent stores of one type, create two instances. To share a resource, hold it in the factory and return it to each consumer. The [counter example](https://github.com/v-grabko1999/seagull_example/blob/main/test/scaffold/testdata/resources/internal/service/service.go) uses two in-memory instances and one SQLite database. Pointer identity applies within a process.

### Composition hooks

- Embed a shared marker and declare `var _ = rpc.NewNode[AV]("chat-video")` to select services. Remove profile declarations to build a single server. The [worker guide](distribution.md) covers examples, issuance, startup, and migration.
- Applications with workers provide `func NewFactory(profile string) *Factory` in the service package. A single-process app can pass a factory directly to `api.NewApplication`.
- `Factory.Close() error` releases resources, including those prepared before a partial startup failure. `Factory.NodeFlags(*flag.FlagSet)` declares worker flags owned by the application. The chat example adds `-db`.
- Declare a private interface, owner with `rpc.ServerOnly`, and factory argument for an explicit [server callback](../rpcgen/README.md#server-callbacks). `dependencies.json` records these edges, roots, and profiles. Local Go calls inside the service do not add hops.
- `seagull.Load[T]("app.ini")` and `seagull.Load[T]("app.json")` use the same [embedded loader](../config/README.md). Binaries importing it embed the complete `seagull/config/` directory. Keep worker credentials, private keys, and passwords elsewhere.
- The [CLI](../cmd/seagull/README.md) scaffolds Go-only, API-only, and full projects. Use `module`, `service`, `contract`, and `client` to add components. `clients` updates generated API rules for a method or service. `client NAME --remove` removes the rules and unmodified wrappers while preserving the manually written client. The server checks access independently.

## Commands for verification

Run from the common parent directory. Cross-version and SQLite upgrade tests require saved snapshots and a corresponding trusted executable. These commands are provided for reproduction.

```sh
(cd seagull-rpc-ts && npm ci && npm run typecheck && npm run lint && npm test && npm run build && npm run test:scaffold)
(cd seagull-rpc && make cli)
(cd seagull_example && make sql && make headless && make server desktop)
for repo in seagull-rpc seagull-rpc-ts seagull_example
do
  (cd "$repo" && go vet ./... && go test -count=1 -timeout=12m ./... &&
    GOWORK=off go test -race -count=1 -timeout=14m ./...)
done
(cd seagull_example && node --test test/pwa-cluster.mjs)
(cd seagull_example && node test/versions.mjs "$HISTORY/g1" "$HISTORY/g2" "$HISTORY/g3")
(cd seagull_example && SEAGULL_PREVIOUS_SERVER="$PREVIOUS_SERVER" go test -race -count=2 -run '^TestSQLiteUpgrade$' ./test/integration)
(cd seagull_example && SEAGULL_STRESS=10m SEAGULL_SEED=482 go test -count=1 -v -timeout=20m -run '^TestClusterStress$' ./test/integration)
(cd seagull_example && SEAGULL_STRESS=20m SEAGULL_SEED=424242 go test -race -count=1 -v -timeout=40m -run '^TestClusterStress$' ./test/integration)
```

`HISTORY` points to the G1, G2, and G3 snapshots. `PREVIOUS_SERVER` points to the separately built trusted binary with a compatible protocol. When protocols differ, use `SEAGULL_PREVIOUS_PROJECT` as described in the [database upgrade guide](https://github.com/v-grabko1999/seagull_example/blob/main/README.md#database-upgrades-and-client-compatibility). Without historical input, the SQLite test uses the current code for both phases. Local connections, Chrome, and the platform libraries for Wails are needed for the corresponding checks.

## Historical results

- All three modules passed `go test` and `go vet`. With `GOWORK=off` and `-race`, 27 framework packages, 1 driver package, and 13 chat packages with tests or benchmarks passed. The `pwa` build passed. Two generation and build passes preserved API, SQL, and entry-point hashes. A separate check compared 22 files including Wails bindings after `go generate ./...` and `make bindings`.
- The [Go-only build](../cmd/seagull/embedded_test.go) ran with `CGO_ENABLED=0` and only Go in `PATH`. The test checked RPC results and distinct server and worker PIDs after removing the source configuration directory. At the time, third-party `google/uuid` could pull in standard `database/sql/driver` interfaces. The SDK’s own code did not import SQL, and the binary did not include `database/sql` or SQLite.
- [Switching modes](https://github.com/v-grabko1999/seagull_example/blob/main/test/integration/mode_test.go) passed both ways in an isolated copy. Removing the declarations removed all three obsolete worker executables. `/nodes` returned 404 and `issue-node` was rejected. Browser ticket sign-in, publication, and JavaScript export passed. Restoring profiles reproduced the generated files byte-for-byte and another worker read the message.
- [Applications created by the CLI](../cmd/seagull/main_test.go) checked methods, streams, overwrite prevention, and multiple Go APIs. The [TypeScript and JavaScript scaffold scenarios](https://github.com/v-grabko1999/seagull-rpc-ts/blob/main/test/scaffold.mjs) removed one client and verified the others. Cases covered a component with no store and two services using hand-written SQLite and memory stores.
- Historical queries and migrations matched the later copies at that time. [Database upgrade from the previous binary](https://github.com/v-grabko1999/seagull_example/blob/main/test/integration/sqlite_upgrade_test.go) passed twice with `-race` and covered password sign-in, the saved ticket, history, bookmarking, repeated `OperationID` with matching and conflicting text, a new write, and `PRAGMA integrity_check`.
- The TypeScript SDK passed typecheck, ESLint, build, and 158 tests. The [version matrix](https://github.com/v-grabko1999/seagull_example/blob/main/test/versions.mjs) ran nine pairs, 18 Go scenarios, and 36 TypeScript scenarios. These are selected interactions. The old composition and configuration APIs fall outside the supported interface.
- Chrome passed the [chat scenario](https://github.com/v-grabko1999/seagull_example/blob/main/test/pwa-cluster.mjs) with workers joining, failing, and a server restart. The full scaffold returned HTTP 404 without UI and used WebRTC with PWA. A scaffolded Wails window in private Xvfb showed Go QUIC. The chat desktop app registered and published through a worker. After shutdown, the test verified two unique messages and SQLite integrity.
- Before the timeout fix, the [cluster stress test](https://github.com/v-grabko1999/seagull_example/blob/main/test/integration/cluster_stress_test.go) with `-race` confirmed 52,831 operations in 20 minutes at seed 424242. A continuous subscriber received 52,831 events. Simulated failures led to 12,783 deadline retries and 2,166 disconnect retries. The SQLite integrity check passed.
- The [three-generation harness](benchmarks-locality/measure.sh) passed a short functional run in 343 groups. Those timings were excluded from performance comparisons. The [full run](benchmarks-architecture/matrix.md) recorded 2,991 measurements across 472 groups. Four chat matrices covered 486,000 publications and 61,470,000 deliveries. Five executables were built and started seven times on each version. The [separate report](benchmarks-architecture/README.md) includes before-and-after measurements and regressions.
- A separate [Chrome test](benchmarks-architecture/README.md#eight-sessions-in-chrome) of the generated TypeScript API ran 10,240 publications and 81,920 deliveries in 20 runs over WS and WebRTC with one QUIC worker. In the [Go client series](benchmarks-architecture/README.md#number-of-recipients-with-one-node) with 500 sessions and one worker, WS was fastest on this host.
- In [longer placement measurements](benchmarks-architecture/README.md#longer-placement-measurements), all eight `Send128` variants kept the same hop counts and median allocations. The repeated QUIC series with 500 clients showed a 2.40% throughput decline and a 2.74% CPU increase in a follow-up at a target of 60 publications/s. A [72-run comparison](benchmarks-architecture/quic.md) covered 18 million deliveries, four binary pairings, and 24 CPU profiles.

## Timeout during admission

An extra ten-minute non-race run with seed 482 failed at 568 seconds. Client 3’s call `482-3-10871` had a 1 ms budget and returned “Sign in first” (translated from the recorded message). In both older Identity code and relocated session code, a deadline while waiting for a lock could look like an absent grant. A dedicated test reproduced that sequence. The stress log did not record the precise lock acquisition order.

The [session check](https://github.com/v-grabko1999/seagull_example/blob/main/internal/service/sessions.go) now returns context errors separately from access decisions. Endpoint, revision, expiration, name, ID, and permission checks still apply. Ordinary 401 refusals do not qualify for timeout retry.

- The [controlled lock test](https://github.com/v-grabko1999/seagull_example/blob/main/internal/service/sessions_test.go) passed 30 times with `-race`. Canceled bookmark and logout operations did not change data or the session.
- The [RPC reply test](https://github.com/v-grabko1999/seagull_example/blob/main/test/integration/distribution_test.go) ran ten times per code. Normal refusal returns `401` for valid fields and leaves `400` for invalid fields. Codes `408`, `499`, and `503` reach the client even when its fields are invalid. Three race runs of authorization, lost response, and worker failure also passed.
- After the fix, ten minutes with seed 482 confirmed 45,841 operations and 45,841 events, with 11,040 deadline retries and 1,560 disconnect retries. SQLite passed its integrity check.
- The final 20-minute race run with seed 424242 confirmed **51,725 operations and 51,725 events**. It recorded 12,564 deadline retries and 2,172 disconnect retries under injected failures. All three profiles ran, `integrity_check=ok`, and the race detector reported no errors. The operation count depends on failure timing and retries and is not a speed measurement.

Waiting on `sync.RWMutex` does not stop when a context expires. A server goroutine can remain blocked past the deadline. It checks cancellation after acquiring the lock and before touching data.

## Generator scenarios

Numbers refer to the 20 original verification scenarios. Disposable applications and binaries were generated outside the source tree. The test and fixture files remain in source control.

| Scenarios | Test and observable result |
| --- | --- |
| 1, 2, 10, 16, 17 | A [minimal Go project](../cmd/seagull/embedded_test.go) starts separate binaries and computes a result from JSON and INI. It checks the profile prefix, executor PID, and three copies of the text. The [build test](../cmd/seagull/build_test.go) covers single process, profile changes, and return to a single process |
| 3, 4, 6, 7, 9 | [Full and API-only applications](https://github.com/v-grabko1999/seagull-rpc-ts/blob/main/test/scaffold.mjs) test PWA, Wails, different Go, TypeScript, and JavaScript API selections, `Echo` and `Archive` calls, and JS client removal |
| 5, 7, 8, 19 | The [CLI](../cmd/seagull/main_test.go) creates `native` and `bot` with distinct APIs and exercises messaging and both stream modes. [Ownership tests](../rpcgen/integration/composition_test.go) cover hand-written files |
| 11–15, 18 | [Application code](https://github.com/v-grabko1999/seagull_example/blob/main/test/scaffold/testdata/resources/internal/service/service.go) opens one SQLite database and two in-memory counters per factory. Before the worker joins, Left, Right, Left yield `1/1 → 1/2 → 2/3`. After join, Right, Left, Right yield the same sequence on another factory |
| 20 | [Partial startup rollback](../rpcgen/integration/composition_test.go) covers cleanup, repeated close, and separate processes. [Managed worker tests](../cluster/nodehost/managed/main_test.go) cover exit before service initialization |

## Historical independent review

Three independent read-only reviews checked their findings against source. Follow-up looked again at worker creation, CLI rollback, and cancellation handling. Those follow-ups reported no additional defects in the changes they reviewed. Tests ran separately.

| Area | Finding and verification |
| --- | --- |
| Application and client boundaries | The review identified an extra Go dependency for `make pwa-ui`. The example and full scaffold now use an existing generated API for that target. The example UI build passed with a dedicated `PATH` without Go. The full server build generates the API |
| Framework, CLI, and templates | Workers previously constructed a zero-value factory. The [managed worker startup](../cluster/nodehost/managed/main.go) uses an application factory. The [constructor test](../cmd/seagull/embedded_test.go) covers required initialization and different server and worker values. [Lifecycle tests](../cluster/nodehost/managed/main_test.go) check one close on flag, credential, startup, and shutdown paths |
| Failed CLI generation | Tests reproduced leftover files and modified client rules. The [CLI](../cmd/seagull/clients.go) checks content before rollback. [Tests](../cmd/seagull/main_test.go) cover service and contract collisions, retry, and preserving concurrent edits |
| Multiple stores | An independent check located the [application-owned test](https://github.com/v-grabko1999/seagull_example/blob/main/test/scaffold/resources_test.go). It builds with the real CLI. Its [RPC fixture](https://github.com/v-grabko1999/seagull_example/blob/main/test/scaffold/testdata/resources/runtimecheck/counter_test.go) distinguishes shared SQLite from two private memory counters |
| Authorization, transactions, and concurrency | Review found no additional blockers in the tested snapshot. The checks covered the commit boundary, grant revocation during publication, lost replies, worker crashes, same-ID retries, and session restoration |

Call-graph results were cross-checked against source and `go list -deps`. The application supplied constructors to three entry points. Direct `api.NewApplication` calls remained in server startup and the lifecycle benchmark. The builder list had eight references from seven functions. [Framework](../internal/architecture/boundaries_test.go) and [application](https://github.com/v-grabko1999/seagull_example/tree/main/test/architecture) dependency tests run without an external graph database.

## Limits of the historical results

The environment was Linux amd64 with local connections. A single host cannot model mobile networks, varying NAT, or WAN paths. The example uses one active server and one local SQLite file shared by its workers. Publication idempotency does not guarantee delivery to disconnected subscribers. The client fetches history after reconnecting. Windows and macOS desktop windows were outside these runs.
