# Earlier chat distribution verification

> These results belong to the versions and snapshots tested at the time. Links to relocated tests may point to the current code. See the [architecture review](refactoring.md) and [paired measurements](benchmarks-architecture/README.md) for later work.

[Placement and authorization](distribution.md) · [Architecture](architecture.md) · [Benchmarks](benchmarks.md)

The December 28–29, 2026 [test environment](benchmarks.md) covered all three local modules over loopback. In version comparisons, the baseline was the saved working trees before the changes, including local edits already present in those trees.

| Check | Historical result |
| --- | --- |
| Go before the changes | Tests passed in 22 framework packages, 1 TypeScript driver package, and 5 example packages |
| Go after the changes | `go vet`, normal tests, and race tests passed in the three modules, with 22, 1, and 7 tested packages respectively. The example also passed with `GOWORK=off` |
| Two workers, one occupied slot each | [TestOppositeDependenciesAtCapacity](../cluster/nested_test.go) occupied both workers. Each called a dependency, both dependencies ran locally, and both slots were released. All 75 race runs passed |
| [Admission and failure handling](https://github.com/v-grabko1999/seagull_example/blob/main/test/integration/distribution_test.go) | A guest invoking a direct call, Virtual, a batch, or a stream did not reserve Chat capacity. The Auth refusal prevented Send. Losing the response after a write required explicit retry with the same `OperationID` |
| [Ownership](https://github.com/v-grabko1999/seagull_example/blob/main/test/integration/owner_test.go) and [tracing](https://github.com/v-grabko1999/seagull_example/blob/main/test/integration/tracing_test.go) | Revocation between reservation and publication blocked the write. One trace joined admission, Auth, Chat, and private calls. Checks covered nesting and excluded test secrets |
| Go compatibility | The baseline client with the newer server and the newer client with the baseline server passed registration, Send, bookmarks, two export flows, sign-in restoration, and revocation. The Chat worker matched its server in both cases |
| TypeScript | The baseline passed 152 tests and the new snapshot passed 156. Type checking, lint, and build passed. Four client/server version pairs ran in separate processes with four stream size sets. The client retained its session after a timeout |
| [Two SDK copies](https://github.com/v-grabko1999/seagull-rpc-ts/blob/main/test/compression.test.ts) | The newer SDK coordinates shared Zstandard initialization. Mixed versions in one process used [separate WASM instances](https://github.com/v-grabko1999/seagull-rpc-ts/blob/main/README.md) |
| [PWA](https://github.com/v-grabko1999/seagull_example/blob/main/test/pwa-cluster.mjs) | Two Chrome profiles tested shared and private messages, video, export, restored sign-in, and sign-out. Both profiles kept running after a test worker received `SIGKILL`. A new worker joined with another capacity |
| Wails | Linux WebKit in Xvfb completed registration, publication, bookmarking, and video with a combined worker. After stopping the worker, the same window published a second message and verified history, the bookmark, and sign-out |
| Generation reproducibility | Two `make bindings` runs produced the same 16 files across four generated directories, including the JavaScript exporter. Rebuilding `driver/browser.js` produced the same SHA-256 digest |

## Extended runs

The [stress test](https://github.com/v-grabko1999/seagull_example/blob/main/test/integration/cluster_stress_test.go) runs four clients, one server, and a temporary SQLite database while workers join and leave with varying capacity. Clients publish, repeat selected requests, check history, add and delete bookmarks, stream exports, sign out, and sign back in.

| Run | Seed | Confirmed unique publications | Deadline retries | Disconnect retries |
| --- | ---: | ---: | ---: | ---: |
| 10 minutes | 482 | 47,937 | 5,692 | 849 |
| 15 minutes with `-race` | 424242 | 38,480 | 9,555 | 206 |

Both runs verified contiguous IDs, the last 100 messages against their receipts, and the order of received broadcast events. The event check covered the data actually received during active sessions. Each worker received requests for its announced services. After shutdown, goleak reported no new unfinished goroutines and there were no race reports.

Some requests deliberately used 1 ms deadlines. The test client retried after those deadlines with the same `OperationID`. The disconnect counter includes reads and streams. The test client retried them when the outcome was unknown during a worker disconnect. The gateway never replayed a forwarded call automatically. Retry counts varied with scheduling and machine speed, so these runs do not measure throughput.

## Reproduce the functional tests

Start from the framework root after [setting up the example](https://github.com/v-grabko1999/seagull_example/blob/main/README.md).

```sh
go test -race -cpu=1,2,8 -count=25 -timeout=4m -run '^TestOppositeDependenciesAtCapacity$' ./cluster
cd ../seagull_example
SEAGULL_SEED=482 SEAGULL_STRESS=10m go test -v -count=1 -timeout=40m -run '^TestClusterStress$' ./test/integration
SEAGULL_SEED=424242 SEAGULL_STRESS=15m go test -race -v -count=1 -timeout=40m -run '^TestClusterStress$' ./test/integration
make build
node --test test/pwa-cluster.mjs
```

## Generation reproducibility

This was the Linux verification command from the example snapshot. The older paths and runtime filename below are part of the historical layout. See [current verification commands](verification.md#commands-for-verification) for the present tree.

```sh
set -e
checks=$(mktemp -d)
for n in 1 2
do
  make bindings
  find internal/generated cmd/clients/pwa/src/generated cmd/clients/transcript/src/generated \
    cmd/clients/wails/frontend/src/generated -type f -print0 |
    LC_ALL=C sort -z | xargs -0 sha256sum > "$checks/$n"
done
diff -u "$checks/1" "$checks/2"
cmp cmd/clients/transcript/src/generated/cryptorpc.js ../seagull-rpc-ts/driver/browser.js
rm "$checks/1" "$checks/2"
rmdir "$checks"
```
