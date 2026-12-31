# Seagull RPC build and distribution verification

> Historical report from December 29, 2026 on TERRA, Linux amd64. Results refer to the tested snapshots. The compatibility runs do not establish support for earlier builds under the [current wire protocol](protocol.md). Links to relocated tests point to their current locations.

[Architecture](architecture.md) · [Profiles and migration](distribution.md) · [Architecture review](refactoring.md) · [Measurements](benchmarks-locality.md) · [Earlier iteration](verification-previous.md)

## Baseline

All three working trees contained local changes at the start of the iteration. The saved baseline includes those changes, new files outside Git, branch state, diffs, and earlier reports. Reproduction requires the snapshots. The HEAD entries below identify their bases.

| Project | Branch | Baseline HEAD |
| --- | --- | --- |
| `seagull-rpc` | `main` | `6c118842c1cb50416510cff1b650f6e3a5117534` |
| `seagull-rpc-ts` | `main` | `35d37b0f51356c7fb5396cf0b723677e56215409` |
| `seagull_example` | `main` | `106e9a2ee99a9aac194b0e9a0603478cf8ebbd57` |

[Snapshot SHA-256 hashes](benchmarks-locality/snapshots.sha256) cover six archives from the two iterations and additional measurement environment files. Historical source was kept outside Git. The [original measurements](benchmarks/) and [earlier distribution report](benchmarks.md) were verified against their checksums.

## Tests on the historical snapshots

| Area | Verification |
| --- | --- |
| [Commands and binaries](../cmd/seagull/build_test.go) | An isolated application ran the real `go tool seagull`. Cases covered no markers, inactive markers, one profile, and multiple profiles including a combined profile. The CLI rejected `-workers`, `-nodes`, and `-services`. Tests covered repeated builds, rename, removal, and collisions with application files |
| [Go profile declarations](../rpcgen/integration/nodes_test.go) | `rpc.NewNode`, two services sharing a marker, constant expressions, and type and import aliases passed. Nested calls, duplicates, pointers, empty profiles, invalid names, and unexported types were rejected. A package with a panic in `init` was not executed during generation |
| [Configuration](../rpcgen/placement_test.go) and [dependency graph](../rpcgen/graph_test.go) | Old `nodes` sections including `{}`, duplicate keys, ID collisions, obsolete placement, unknown services, bad constructors, cycles, ambiguous owners, and invalid signatures were rejected |
| [Real generation](../rpcgen/integration/composition_test.go) | Direct and transitive interface dependencies, explicitly chosen implementations, and rejection of a concrete ServerOnly dependency without an interface or a ServerOnly root. Cases covered shared instances, reverse-order cleanup, and independent maps in two processes |
| [Generator and execution](../rpcgen/integration/integration_test.go) | Two dependency paths to the same server-side Room produced two exact `SG001` notices with file and line. The single-process configuration produced no warnings. The generated application ran with `-race` |
| [Locality](../cluster/local_tree_test.go) | Counts of executed methods and server spans matched across all 54 combinations with depths 1, 2, 5, 10, 20, and 50. Another root could not call a private method |
| [Worker credentials](../cluster/nodehost/seagull/nodehost_test.go) | Issuance without restart, [concurrent initialization](../cluster/nodehost/seagull/concurrency_test.go), unique IDs, profile verification, exact roots, and rejection of unauthorized connections |
| [Access](https://github.com/v-grabko1999/seagull_example/blob/main/test/integration/distribution_test.go) | Guest direct calls, Virtual, batches, and streams were rejected before reservation. Tests covered policy refusal, a lost result, lack of automatic replay, and a conflicting body with a previously used receipt |
| [Revocation](https://github.com/v-grabko1999/seagull_example/blob/main/test/integration/owner_test.go) and [blocked SQLite writer](https://github.com/v-grabko1999/seagull_example/blob/main/test/integration/disconnect_test.go) | Revocation between reservation and publication prevented the write. Grant expiry bounded a delayed DELETE after disconnect. Cases covered policy-check failures, protected writes, peer calls, and Video |
| [SQLite across processes](https://github.com/v-grabko1999/seagull_example/blob/main/internal/modules/room/process_test.go) | Eight writers with a shared `OperationID` and individual writes, two readers, process exit after commit, and retry through a different process. Messages and receipts remained available without duplicates |
| [Crash after commit](https://github.com/v-grabko1999/seagull_example/blob/main/test/integration/worker_crash_test.go) | A separate process using `api.NodeBuilders()["chat"]` exited with code 73 after a write. The client received 502, the active subscriber saw the event before manual retry, and a different worker returned the existing receipt without a second event |
| [Shared storage](https://github.com/v-grabko1999/seagull_example/blob/main/internal/storages/db_sql/gateway_test.go) and [profiles](https://github.com/v-grabko1999/seagull_example/blob/main/test/integration/profiles_test.go) | Verified schema readiness, WAL, [write contention](https://github.com/v-grabko1999/seagull_example/blob/main/internal/storages/db_sql/cancel_test.go), concurrent writes, reads on another worker, and [history after restart](https://github.com/v-grabko1999/seagull_example/blob/main/internal/modules/room/room_test.go). Tests used temporary files instead of `:memory:` |
| [Trace](https://github.com/v-grabko1999/seagull_example/blob/main/test/integration/tracing_test.go) | Chat reservation, early refusal, absence of hidden authorization callbacks, and checks for test secrets in trace attributes |
| [Leaks](https://github.com/v-grabko1999/seagull_example/blob/main/test/integration/distribution_test.go) | goleak ran after shutting down clients, workers, an unclosed-write stream, the WebSocket server, and the database |

## Historical results

All checks in this table passed on the recorded snapshots. See the [commands below](#commands-for-verification).

| Check | Result |
| --- | --- |
| Go | `go vet ./...`, `go test -count=1 ./...`, and `go test -race -count=1 ./...` passed in three modules. Both test runs returned `ok` for 24 framework packages, 1 driver package, and 8 example packages, including the benchmark-only `internal/measurement`. The example also passed separately with `GOWORK=off` |
| Shuffled race run | `go test -race -shuffle=482 -count=1 -timeout=12m ./...` passed in all three modules. The full Chrome PWA scenario passed again afterward |
| TypeScript | Typecheck, lint, build, and 156 tests in 10 files |
| [Measurement harness](benchmarks-locality/measure.sh) | The short functional run `SMOKE=1` passed 343 groups with the local Go workspace and again in a copy without `go.work` or `go.work.sum`. Those timings were excluded from performance comparisons |
| [Version compatibility](https://github.com/v-grabko1999/seagull_example/blob/main/test/versions.mjs) | G1, G2, and G3 formed nine client/server pairs. Two Go runs per pair made 18 runs covering registration, messages, bookmarking, export, resume, and revocation. Each worker matched its server. Four stream size cases per pair made 36 TypeScript scenarios covering unary, batch, streams, timeout, and a later call on the same session |
| Repeated race checks | 75 runs of opposite callbacks with two occupied workers. 150 runs each across 1, 2, and 8 Go logical processors for selected disconnect, cancellation, and stream final-response tests. 15 additional runs of the example’s crash and shutdown checks |
| [Delivery benchmark checks](https://github.com/v-grabko1999/seagull_example/blob/main/test/integration/chat_parallel_benchmark_test.go) | Race detection on clients and gateway, 10 clients, 0, 1, or 2 workers, two routing keys, two placement modes, and two runs of 100 publications. All 24 runs passed. Child workers used ordinary binaries. The performance report excludes these timings |
| Generation | Two consecutive `make bindings` runs produced 21 byte-identical files. SHA-256 of the sorted hash list was `fbd05d09d4ae402a6550c71e54a960458b3df283970837222de2e245e5a07730`. Compared with the pre-`NewNode` variant, only `.rpcgen-files.json` was added. The other 20 files matched |
| Build and start | `make cli` and `make build` built PWA, Wails, server, and three workers. An isolated copy without profile declarations built one server and passed `go test ./...`. Both servers started without arguments and served PWA. The single-process server returned HTTP 404 at `/nodes` and created no worker key. The distributed build issued new credentials while running |
| [PWA](https://github.com/v-grabko1999/seagull_example/blob/main/test/pwa-cluster.mjs) | Two real headless Chrome clients checked local publishing, one and two Chat workers, private delivery, worker failure, combined profile, server restart, and local fallback. Chat rejected a Video credential |
| Wails | Isolated Xvfb ran the built Linux client, server, and `seagull-node-chat-video`. The UI registered a user, published, saved a bookmark, and played “Coast.” After `SIGKILL` on the worker, the same window published again and signed out. The database had 2 messages, 1 bookmark, 0 active grants, 0 sign-ins, and `integrity_check=ok` |

The checks ran over loopback on Linux amd64. Windows, macOS, mobile browsers, WAN latency, and multiple active servers on a shared database were outside this test environment.

## Extended runs and failures fixed

The [stress test](https://github.com/v-grabko1999/seagull_example/blob/main/test/integration/cluster_stress_test.go) exercises one server, one shared SQLite file, and workers joining and leaving in sequence. Clients publish and retry, read history, manage bookmarks, export streams, sign out, and sign in again. An independent subscriber stays connected. Exiting a worker immediately after commit is tested separately.

| Snapshot | Duration | Seed | Confirmed publications | Subscriber events | Deadline retries | Disconnect retries |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| After transaction fixes | 10 min | 482 | 47,947 | 47,947 | 9,359 | 707 |
| After splitting Relay directions | 10 min | 482 | 47,930 | 47,930 | 9,976 | 722 |
| After splitting Relay directions | 15 min with `-race` | 424242 | 34,891 | 34,891 | 8,681 | 543 |
| With `NewNode` | 10 min | 482 | 47,945 | 47,945 | 9,748 | 751 |
| After the stream shutdown fix | 10 min | 482 | 47,959 | 47,959 | 8,788 | 870 |
| After the stream shutdown fix | 20 min with `-race` | 424242 | 52,769 | 52,769 | 13,144 | 439 |
| Final queue policy | 10 min | 482 | 47,994 | 47,994 | 7,326 | 1,003 |
| Final queue policy | 20 min with `-race` | 424242 | 48,839 | 48,839 | 12,175 | 578 |

The [completed and interrupted runs](benchmarks-locality/stress.csv) include setup and shutdown time. Each successful row returned `PRAGMA integrity_check = ok` and verified contiguous IDs, the last 100 messages, and broadcast order. goleak reported no new unfinished goroutines and the race detector reported no data races. The test deliberately uses some 1 ms deadlines. Retries vary with scheduling and include reads and streams. The test client retries publication with the same `OperationID`. These counts do not measure RPC throughput. One intermediate run with seed 482 was terminated and excluded from the table.

### Failures found

1. A simultaneous worker disconnect and open upload originally lost the result and caused WebSocket 1006. A [live-session test](../cluster/relay_failure_test.go) also found a lost application refusal. [Relay](../rpc/placement.go) now ends forwarding to the worker while preserving the client response path.
2. In the next race run, export returned `context canceled` at 431 seconds. A [separate test](../rpc/stream_shutdown_test.go) reproduced worker session shutdown while an auxiliary route still accepted writes. Previously, the worker handler could return its own cancellation to the client. [ServeStream](../rpc/stream.go) discards a worker's result once its session is lost and the gateway reports `cluster.UnknownOutcome`. While the session is alive, the handler can still intentionally return application cancellation. WS checks reproduced worker loss and application refusal both before and after FIN. The stress test kept its existing cancellation criteria.
3. SQLite contention delayed revocation cleanup after a session disconnect. Deletion is retried separately and the gateway renews grants only for active channels. The four-second lifetime and transactional permission check are explained in [session authorization](architecture.md#session-authorization-and-recovery). Writes that already passed the check and committed remain stored.
4. At 202 seconds in a pre-fix run, the client received `sql.ErrTxDone` because `database/sql` had rolled back a canceled transaction before error handling. [Normalization](https://github.com/v-grabko1999/seagull_example/blob/main/internal/storages/db_sql/room.go) recovers the cancellation reason only for matching errors with an ended context. Successful commits and other errors are preserved.
5. Broadcasting 500 messages to 500 participants at once overflowed the original 64-event queue. The [first check](benchmarks-locality/burst-before.txt) recorded 494, 499, and 499 failed operations with 0, 1, and 8 workers respectively. It is a failure reproduction and is excluded from the timing tables. Chat adopted `rpc.NewSessions(512)` and queues references to shared events. The library default is still 64. [Queue tests](../rpc/events_test.go) cover capacity. A subscriber that cannot keep up can still disconnect. The same three cases and the full [publication matrix](benchmarks-locality.md) were rerun afterward.

Generation checks also found inconsistent provider selection for two differently typed parameters, lost cleanup after a constructor error, and accidental overwrite of edited files. The corrected generator uses one provider for both dependencies, captures cleanup before checking the error, and validates edited files against the hash manifest. See [regeneration](../rpcgen/README.md#regeneration) for first-run rules.

## Commands for verification

These commands are adapted to the current paths. To reproduce the historical numbers, use the saved snapshots. Paths start from the common parent of the three checkouts. Install the Go, Node.js 24, Wails, and Chrome prerequisites described in [example setup](https://github.com/v-grabko1999/seagull_example/blob/main/README.md). For a fresh checkout, initialize the chat identity with `(cd seagull_example && go tool seagull key init)`. Pause other tests when recording performance data.

```sh
set -e
(cd seagull-rpc-ts && make sdk && npm run typecheck && npm run lint && npm test)
(cd seagull-rpc && make cli)
(cd seagull_example && make build)
for project in seagull-rpc seagull-rpc-ts seagull_example
do
    (cd "$project" && go vet ./... &&
        go test -count=1 -timeout=9m ./... &&
        go test -race -count=1 -timeout=12m ./... &&
        go test -race -shuffle=482 -count=1 -timeout=12m ./...)
done
(cd seagull_example && GOWORK=off go test -count=1 -timeout=9m ./...)
(cd seagull_example && node --test test/pwa-cluster.mjs)
```

For cross-version checks, unpack snapshots with their relative `replace` directives under `$HISTORY/g1` and `$HISTORY/g2`. The matrix injects [temporary tests](https://github.com/v-grabko1999/seagull_example/tree/main/test/testdata/versions) using overlays and preserves the saved trees.

```sh
(cd seagull_example && node test/versions.mjs "$HISTORY/g1" "$HISTORY/g2" "$HISTORY/g3")
(cd seagull-rpc && go test -race -cpu=1,2,8 -count=50 -timeout=6m \
    -run '^Test(StreamShutdownDoesNotSendWorkerCancellation|RelayFailureWithOpenUpload|LostStreamLaneAfterFIN|CancellationAcrossWorkerAndCallback)$' \
    ./cluster ./rpc ./internal/seagull/session)
(cd seagull-rpc && go test -race -cpu=1,2,8 -count=25 -timeout=6m \
    -run '^TestOppositeDependenciesAtCapacity$' ./cluster)
(
    set -eu
    cd seagull_example
    run=$(mktemp -d /tmp/chat-race.XXXXXXXX)
    trap 'rm -rf -- "$run"' EXIT
    node test/prepare-bench.mjs "$run"
    cd "$run/seagull_example"
    export SEAGULL_BENCH_SIGNER_DIR="$PWD"
    export SEAGULL_BENCH_NODE_BIN="$PWD/bin/seagull-node-chat"
    GOMAXPROCS=8 SEAGULL_BENCH_INFLIGHT=10 SEAGULL_BENCH_MAX_CLIENTS=10 \
        SEAGULL_BENCH_MAX_NODES=2 go test -race -run '^$' \
        -bench '^BenchmarkChatSend(Parallel|Processes)$/^clients=10$' \
        -benchtime=100x -count=2 -timeout=8m ./test/integration
)
(cd seagull_example && SEAGULL_SEED=482 SEAGULL_STRESS=10m go test -v -count=1 \
    -timeout=40m -run '^TestClusterStress$' ./test/integration)
(cd seagull_example && SEAGULL_SEED=424242 SEAGULL_STRESS=20m go test -race -v -count=1 \
    -timeout=40m -run '^TestClusterStress$' ./test/integration)
```

### Generation reproducibility

A historical check after moving clients to `clients/apps` and adopting standard Wails bindings produced **17 identical files** on two runs, including every `cmd/nodes` entry point. The sorted hash list was `16ee98602cfbdf30d20c05af5bc8a3087cee8e9efda3788f4067424274c392a7`. The earlier count in the results table came from the locality snapshot. When comparing generated browser JavaScript with the library, include the generator’s ownership header.

Run the following from `seagull_example` to compare a current pair of generations. The count and digest can differ from the historical ones.

```sh
set -e
checks=$(mktemp -d)
for n in 1 2
do
    make bindings
    test ! -e clients/apps/wails/frontend/src/generated
    find internal/generated clients/apps/pwa/src/generated \
        clients/apps/transcript/src/generated clients/apps/wails/frontend/bindings cmd/nodes \
        -type f -print0 | LC_ALL=C sort -z | xargs -0 sha256sum > "$checks/$n"
done
diff -u "$checks/1" "$checks/2"
wc -l "$checks/1"
sha256sum "$checks/1"
{
    printf '%s\n' '// Code generated by rpcgen. DO NOT EDIT.'
    cat ../seagull-rpc-ts/driver/browser.js
} | cmp - clients/apps/transcript/src/generated/seagull.js
```

### Clean single-server build

In a throwaway copy of the example beside the same two library checkouts, rename `internal/service/nodes.go` to `internal/service/nodes.go.off`. Leave the `AV`, `ChatNode`, and `VideoNode` type declarations in `services.go`. Run `go tool seagull generate`, `go tool seagull build`, `go test -count=1 ./...`, and `make server`. The new `bin` contains `seagull-server` with an embedded PWA and no worker executables. Worker-specific tests are exercised by the profile build. The [deployment harness](https://github.com/v-grabko1999/seagull_example/blob/main/test/bench-deployment.mjs) builds both modes in temporary directories, compares CLI and `go build` executables, and checks symbols with `go tool nm`. Use binaries with symbols for that comparison.
