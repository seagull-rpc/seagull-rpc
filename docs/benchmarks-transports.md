# Seagull Chat over WebSocket, WebRTC and QUIC

See the [latest six-order comparison](benchmarks-transports/2026-12-31/modular/README.md) and the [broadcast optimization study](https://github.com/v-grabko1999/seagull_example/blob/main/test/vpslab/results/2026-12-30/README.md). The latter covers three compression modes, separate VMs for the gateway and workers, a browser test and matched runs on all three transports.

> The results below describe an earlier revision. Links to relocated tests point to current code. For the current layout and commands, see the [refactoring checks](refactoring.md) and [matched measurements](benchmarks-architecture/README.md).

> This is the baseline before optimization. The [follow-up measurements](benchmarks-transports/optimized/README.md) separate transport changes from event batching in a room with 500 participants and eight workers.

December 29, 2026 · Linux amd64 · single host · SQLite on tmpfs

WebSocket had the highest throughput in this test. In the default application the server selects an upgrade based on client capabilities and [configured priorities](distribution.md#how-the-channel-migrates). This loopback result cannot predict performance over a network with packet loss, NAT or high latency.

The report contains 751 measurements. Across 175 fan-out runs, 87,500 publications produced **16,165,000 verified deliveries** without errors. The other 576 measurements cover individual operations and service placement. These counts exclude earlier diagnostic runs with timeouts.

## Fan-out to 500 participants

Eight separate Chat workers handled up to eight concurrent publications with user-based routing. Each value is the median of six runs of 500 messages, verifying 250,000 events per run. Both hops used the same transport.

| Transport | Publications/s | Deliveries/s | Response p95, ms | Last delivery p95, ms | Last delivery p99, ms |
|---|---:|---:|---:|---:|---:|
| WebSocket | 153,70 | 76 847 | 23,89 | 64,91 | 72,66 |
| WebRTC | 36,50 | 18 250 | 107,06 | 294,63 | 330,68 |
| QUIC | 93,10 | 46 553 | 24,59 | 121,44 | 131,81 |

A separate [mixed run](benchmarks-transports/raw/mixed-webrtc-quic.txt) used WebRTC between clients and gateway and QUIC between gateway and workers, as in the PWA deployment. It achieved **37.49 publications/s** and 18,746 deliveries/s, with 88.57 ms response p95 and 270.48 ms last-delivery p95.

For context, the [earlier G3 matrix](benchmarks-locality/raw/chat-processes.txt) recorded 145.2 publications/s and 69.41 ms last-delivery p95 over WS for the same 500 participants, eight workers and user key. That series was run separately. Use the WS control above for cross-transport comparisons.

### Participant count

Publications per second with eight workers, a user key and up to eight concurrent operations. Configurations with 1–100 clients have one sample each.

| Participants | WebSocket | WebRTC | QUIC |
|---:|---:|---:|---:|
| 1 | 1 200,00 | 932,80 | 1 034,00 |
| 10 | 1 748,00 | 1 689,00 | 1 841,00 |
| 50 | 1 336,00 | 431,00 | 1 034,00 |
| 100 | 772,10 | 216,00 | 560,30 |
| 500 | 153,70 | 36,50 | 93,10 |

### Burst of 500 simultaneous requests

Each participant publishes once. The sender can receive a reply before fan-out completes, so latency at the last recipient is especially important here.

| Transport | Publications/s | Deliveries/s | Response p95, ms | Last delivery p95, ms | Last delivery p99, ms |
|---|---:|---:|---:|---:|---:|
| WebSocket | 158,10 | 79 073 | 200,66 | 3 147,64 | 3 159,48 |
| WebRTC | 38,57 | 19 283 | 279,82 | 12 918,35 | 12 958,93 |
| QUIC | 94,87 | 47 434 | 236,26 | 5 153,26 | 5 263,99 |

### All workers in one process

The same 500 participants, eight workers and up to eight publications in flight. Workers share a process with the clients and gateway.

| Transport | Publications/s | Deliveries/s | Response p95, ms | Last delivery p95, ms | Last delivery p99, ms |
|---|---:|---:|---:|---:|---:|
| WebSocket | 151,90 | 75 969 | 25,44 | 67,29 | 80,77 |
| WebRTC | 37,77 | 18 885 | 102,47 | 264,59 | 311,68 |
| QUIC | 94,20 | 47 100 | 48,19 | 113,26 | 122,74 |

### Individual Send128 call

Median RPCs per second for 128-byte messages. Compare rows within this table. The timer for this operation ends when the method returns.

| Placement | WebSocket | WebRTC | QUIC |
|---|---:|---:|---:|
| Monolith | 2 533.0 | 1 936.5 | 2 164.0 |
| Gateway without workers | 2 525.5 | 1 934.5 | 2 189.5 |
| Video worker only | 2 529.5 | 1 933.0 | 2 209.0 |
| One Chat worker | 1 775.0 | 1 330.5 | 1 500.5 |
| Separate Chat and Video | 1 824.0 | 1 347.0 | 1 509.0 |
| Shared Chat and Video | 1 804.0 | 1 312.5 | 1 525.5 |
| Two Chat workers | 1 822.5 | 1 317.0 | 1 504.0 |
| Busy worker, local execution | 2 468.0 | 1 935.5 | 2 195.0 |

## Host network control

Initial diagnostic runs under background CPU load hit event acknowledgement timeouts. One preliminary QUIC run was interrupted. The comparative runs isolated loopback, removed the background CPU load and checked the active transport. The event acknowledgement timeout remained four seconds. For an explicit QUIC loopback address (`127.0.0.1` or `[::1]`), the local ICE candidates were restricted to that address.

A repeat outside the isolated network namespace used 500 participants, eight workers, eight concurrent publications and user-based routing. Each transport completed 500 writes and 250,000 deliveries without errors. This was also a single-host run. It does not isolate the original cause of the timeouts.

| Transport | Publications/s | Last delivery p95, ms |
|---|---:|---:|
| [WebSocket](benchmarks-transports/raw/host-ws.txt) | 143,70 | 69,80 |
| [WebRTC](benchmarks-transports/raw/host-webrtc.txt) | 38,32 | 246,23 |
| [QUIC](benchmarks-transports/raw/host-quic.txt) | 90,45 | 125,97 |

## Measurement method

The [chat benchmark](https://github.com/v-grabko1999/seagull_example/blob/main/test/integration/chat_parallel_benchmark_test.go) calls the real `Chat.Send`. Each operation occupies a slot until the sender gets a reply and every connected client, including the sender, receives the event. Checks cover author, text, ID, matching operation IDs, duplicates, remote reservation counts, 500 rows in `room_messages` and `PRAGMA integrity_check` for each database. Account setup, connection, login recovery, worker registration and transport migration are outside the timer.

Each client session opens on WebSocket. The server selects the preferred transport. The [transport check](https://github.com/v-grabko1999/seagull_example/blob/main/test/integration/transport_benchmark_test.go) waits for matching profiles and switch counters at both ends and checks the gateway's worker sessions. After the run the harness compares IDs and switch counters again. A disconnect, profile change or reconnection invalidates the measurement.

* `processes` covers 1, 10, 50, 100 and 500 participants, 0, 1, 2, 4 and 8 worker processes, and both `room` and `user` routing. Each combination performs 500 writes with up to eight requests in flight. The first 150 combinations produced 75,000 writes and 9,915,000 deliveries. The 500-participant, eight-worker, `user` configuration ran five more times per transport. Other cells have one observation, so small differences are inconclusive.
* `burst` gives each of 500 participants a slot. `parallel` runs the workers in the gateway process with eight slots. `mixed` pairs WebRTC clients with QUIC workers. Each control ran once.
* `placement` measures individual RPCs in eight deployment configurations with six repetitions of 500 operations for each of four actions. `Send128` ends at the method reply. Use `processes` for end-to-end fan-out. `mono` uses a local registry, `idle` has a gateway without workers and `busy` reserves the only worker for a stream. `replicas` has two Chat workers.
* `rpc-p95` measures the call response, `delivery-p95` the last delivery and `recipient-p95` individual receipts excluding the sender. The median of six p95 values describes a typical run. Throughput depends on the concurrency limit.
* The Go process hosting the gateway and clients uses `GOMAXPROCS=8`. Each separate worker has `GOMAXPROCS=1` and capacity 1024. CPU, allocation and goroutine metrics describe the benchmark process. The SQLite file is on tmpfs. The chat uses its regular 512-event queues and a four-second deadline for acknowledgement of the current event.
* Go clients generate the load. WebRTC uses Pion and QUIC uses quic-go over ICE. This test excludes Vue rendering, WebView and JavaScript execution in Chrome. The [browser test](https://github.com/v-grabko1999/seagull_example/blob/main/test/pwa-cluster.mjs) exercises the PWA upgrade. Latency, packet loss and UDP availability can change the outcome in a real network.

## Migration and failure checks

* All three modules passed `go vet ./...`, `go test -count=1 ./...` and `go test -race -count=1 ./...`. The example also passed regular tests with `GOWORK=off`. The CLI, PWA, Wails, server and three worker binaries built successfully.
* `seagull-rpc-ts` passed `npm run typecheck`, `npm run lint` and 156 tests via `npm test`. The server offered WebRTC to two Chrome clients. Both recorded DataChannel writes during publication. The scenario also covers private transfer, video, worker failure, server restart and sign-in after recovery.
* With a built Wails client and a `chat-video` worker, the server log recorded independent WS-to-QUIC upgrades. After the first publication the worker received `SIGKILL`. Once the worker session had ended, a second publication succeeded without reconnecting Wails. SQLite held two rows and passed its integrity check.
* The [declined upgrade test](https://github.com/v-grabko1999/seagull_example/blob/main/test/integration/migration_test.go) covers remote calls over WS after a failed attempt, migration of the same worker on retry and communication between QUIC and WebRTC clients. The [lost response test](https://github.com/v-grabko1999/seagull_example/blob/main/test/integration/worker_crash_test.go) kills a worker after commit. The client receives `UnknownOutcome`. An explicit retry with the same ID on another worker finds the receipt and avoids a duplicate write.
* Under background load, three interim race tests timed out waiting for QUIC. After restricting local ICE candidates for explicit loopback, the full suite passed. `TestMixedChatAndNodeUpgradeRetry`, `TestDirectChat` and `TestWorkerCrashAfterCommit` then passed three extra repetitions with `-race` and background load.
* The gateway detects a missing QUIC worker through transport timers. The first Chrome check timed out after `SIGKILL`. Worker QUIC then used `MaxIdleTimeout=4s` and `KeepAlivePeriod=1s`. The test waits for session closure before the next call. A call during the disconnect can still fail.

## Reproducing the results

Run from the parent directory of the three Linux checkouts. Install the project dependencies and make `unshare` with user network namespaces, `ip`, Node.js and `benchstat` available on PATH. The benchmark leaves the host network configuration intact and uses disposable databases and identities.

```sh
out=$(mktemp -d)
bash seagull_example/test/bench-transports.sh "$out"
bash seagull_example/test/bench-transports.sh "$out" host
node seagull-rpc/docs/benchmarks-transports/summarize.mjs "$out" > "$out/medians.csv"
```

To rebuild tables, run `bash seagull-rpc/docs/benchmarks-transports/report.sh "$out"`. It overwrites `medians.csv` and `benchstat.txt` beside the script. The main series runs in a network namespace with only loopback. The `matrix` and `repeat` phases can share an output directory. The `host` control is separate.

[Raw measurements](benchmarks-transports/raw/) · [Medians](benchmarks-transports/medians.csv) · [benchstat](benchmarks-transports/benchstat.txt) · [Environment](benchmarks-transports/environment.txt) · [Earlier G1–G3 series](benchmarks-locality.md)
