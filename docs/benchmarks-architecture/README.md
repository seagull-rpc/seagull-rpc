# Chat before and after moving dependencies into the application factory

December 29, 2026 · Linux amd64 · two Xeon E5-2690 v4 CPUs · Go 1.27.5 · one host

[Rerun on the final revision](#rerun-on-the-final-revision) · [Full matrix and binaries](matrix.md) · [QUIC diagnostics](quic.md) · [Three generations](#delegation-cost-with-matched-storage-across-three-generations) · [Chrome](#eight-sessions-in-chrome) · [Historical setup and reproduction](#historical-setup-and-reproduction)

This report compares the snapshot **after transport optimization and before the architecture refactor** with the revision that introduced `service.Factory`, new modules, and a new test client. The first lifecycle, placement, and authorization series ran before the edits. Both pairs of test binaries were retained for later network measurements. The snapshots include uncommitted changes, so reproducing the revisions requires the snapshots as well as the Git identifiers.

The initial comparison recorded **28 000 000 successful deliveries across 56 000 posts**. All 112 network runs used eight separate worker nodes. Each message required one remote execution and four request and response crossings. The factory introduced no reverse RPCs. The [separate transport optimization comparison](../benchmarks-transports/optimized/README.md) uses a different baseline.

## Initial comparison under load

The table shows medians across runs. Each p95 is first calculated within its run. In each pair, the first value is from before the refactor. A post completes for the author when `Chat.Send` returns. Its slot in the eight-post window is released when all 500 participants have received the event.

| Transport on both legs | Pairs | Posts/s | RPC p95, ms | All recipients p95, ms | CPU, ms/post | Allocations/post |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| WebSocket | 6 | 267.90 → 283.55 | 28.59 → 28.19 | 44.54 → 43.87 | 29.45 → 27.93 | 33 926 → 33 892 |
| WebRTC | 16 | 148.90 → 145.50 | 56.86 → 62.15 | 104.48 → 106.06 | 53.51 → 54.81 | 65 813 → 66 333 |
| QUIC | 16 | 208.60 → 206.90 | 33.72 → 31.47 | 71.01 → 71.93 | 38.14 → 38.47 | 30 956 → 30 873 |

In the first six pairs, WebRTC RPC p95 increased from 51.43 to 65.14 ms and QUIC from 31.09 to 34.33 ms. Another ten pairs were run for each transport. In the additional series, WebRTC went from 62.29 to 62.15 ms and QUIC from 34.34 to 31.42 ms. The table pools runs under the same load. The [separate medians](medians.csv) use the labels `Transport` and `Control`.

[Benchstat](benchstat.txt) did not find convincing differences in throughput, response p95, or delivery p95 across the combined load series. For example, WebRTC throughput changed by −2.28% (p=0.151) and response p95 rose by 5.29 ms (p=0.210). WebRTC memory per post fell from 5.40 to 5.03 MiB (−7.02%, p=0.010). Treat these comparisons as descriptive. The repeat was chosen after the first series, many comparisons were made, and equivalence was not established.

## Target of 60 posts/s

Six pairs per transport. Scheduled starts use a shared time origin. In the [data](observations.csv), `lag-p95-ns` measures start delay and `scheduled-p95-ns` includes that delay in response time.

| Transport | Actual posts/s | RPC p95, ms | All recipients p95, ms | CPU, ms/post |
| --- | ---: | ---: | ---: | ---: |
| WebSocket | 60.055 → 60.070 | 1.37 → 1.41 | 15.26 → 15.68 | 52.72 → 52.36 |
| WebRTC | 59.975 → 59.865 | 30.82 → 30.48 | 64.96 → 65.30 | 122.58 → 122.73 |
| QUIC | 60.040 → 60.005 | 10.79 → 12.25 | 31.21 → 33.08 | 85.16 → 87.90 |

QUIC response and delivery p95 rose by 1.46 and 1.87 ms respectively in this series (p=0.310 for both). CPU cost increased by 3.21% (p=0.004), which remains a performance risk. Running at a fixed rate extends the measured interval to about 8.3 s. Background work across 500 sessions and the number of events that combine in the queue affect the cost per post.

## Startup, placement, and authorization

Each revision was measured five times. The eight `ChatPlacement` configurations exercise a 16-row history read, access denied for a guest, export, and a 128-byte post. The series also measures `Lifecycle`, `AuthCheck`, and `PlacementBaseline`, with 480 measurements in total. The crossing count treats each direction of the request and response separately and excludes broadcasts.

| Scenario | µs/operation | Allocations | Crossings |
| --- | ---: | ---: | ---: |
| Server creation | 4 148 → 4 076 | 1 247 → 1 253 | — |
| Node connection | 1 316 → 1 290 | 1 693 → 1 694 | — |
| Server authorization check | 55.77 → 54.29 | 27 → 27 | 0 |
| Node authorization check | 56.99 → 53.38 | 27 → 27 | 0 |
| Guest request with Chat connected | 100.52 → 94.57 | 96 → 96 | 2 |
| Post handled by the monolith | 431.68 → 395.68 | 389 → 389 | 2 |
| Node not yet connected | 418.14 → 399.06 | 389 → 389 | 2 |
| Separate Chat node | 613.72 → 577.08 | 525 → 525 | 4 |
| Combined Chat and Video node | 574.77 → 579.62 | 525 → 525 | 4 |
| Only slot occupied by export, handled by the server | 421.91 → 461.23 | 389 → 389 | 2 |

The last row shows a 9.32% slowdown over five short runs. With a separate Chat node, time fell by 5.97%. The numbers of local and remote executions match between revisions in every mode.

## Rerun on the final revision

The full suite was rerun after independent review and fixes to the CLI and deadline handling. The baseline snapshot was unchanged. The interval in which Tera automatically resumed Monero after a power outage was excluded, together with the earlier incomplete run. Only Monero was paused. After checking system state and CPU activity, the entire series restarted.

The completed rerun contains 480 individual placement, lifecycle, and authorization measurements and 112 network runs. The network runs verified **56 000 posts and 28 million deliveries** without errors. All eight nodes served requests. Counters confirmed one remote execution and four crossings for every post.

| Client and node transport | Pairs | Posts/s before → after | RPC p95, ms | All recipients p95, ms | CPU, ms/post |
| --- | ---: | ---: | ---: | ---: | ---: |
| WS, full window | 6 | 269.90 → 283.85 | 26.63 → 26.61 | 43.10 → 41.85 | 29.28 → 27.87 |
| WebRTC, full window | 16 | 151.20 → 151.30 | 58.72 → 62.14 | 103.61 → 103.36 | 52.77 → 52.72 |
| QUIC, full window | 16 | 210.40 → 205.35 | 33.66 → 32.30 | 70.83 → 74.04 | 37.81 → 38.73 |
| WS, target 60/s | 6 | 60.060 → 60.070 | 1.33 → 1.35 | 15.32 → 14.90 | 52.05 → 51.08 |
| WebRTC, target 60/s | 6 | 59.900 → 60.015 | 34.09 → 35.24 | 65.01 → 64.32 | 122.56 → 121.53 |
| QUIC, target 60/s | 6 | 60.035 → 59.900 | 10.07 → 10.60 | 29.71 → 33.85 | 84.65 → 86.73 |

[Benchstat](final/benchstat.txt) gives inconclusive changes in throughput for WS (p=0.310) and WebRTC (p=0.993) in this rerun. **QUIC lost 2.40% throughput under load** (p=0.016). CPU cost rose by 2.44% (p=0.012). Median time to all recipients went from 32.33 to 34.03 ms. At the target of 60/s, QUIC CPU cost rose by 2.46% (p=0.004), and response p95 measured from the scheduled start rose from 11.58 to 12.99 ms (p=0.015). At the fixed rate, WebRTC response p99 went from 48.82 to 54.51 ms (p=0.015). These p-values are descriptive and are unadjusted for the number of metrics tested.

[Individual measurements](final/observations.csv), [medians for each series](final/medians.csv), and [pooled medians](final/pooled.csv) are retained separately from the initial series. The previous client fetched history within `Resume` and the newer test client calls it explicitly. Both reads occur before timing begins. The application and test client changed between builds. The QUIC transport sources and `quic-go` version are identical. [Binary swap checks and CPU profiles](quic.md) showed that switching only the nodes did not eliminate the difference. At 60 posts/s, median CPU spent in transport stacks per 250 000 deliveries increased from 21.485 to 22.140 s. The experiment did not establish a single cause.

### Longer placement measurements

The short runs were repeated for eight modes, with 12 pairs per mode and alternating revision order. Each of the 192 runs sent 1 000 messages of 128 bytes sequentially. This test measures `Chat.Send` execution time. A separate test measures delivery to 500 participants. In this test the monolith uses local registration in the test process. The full matrix also covers a server built without node declarations.

| Placement | Time before → after, µs | p95 before → after, µs | Allocations before → after | Crossings |
| --- | ---: | ---: | ---: | ---: |
| Monolith | 403.61 → 398.50 | 490.42 → 470.95 | 390 → 390 | 2 |
| No nodes connected | 405.73 → 400.48 | 490.73 → 476.66 | 390 → 390 | 2 |
| Only Video connected | 409.41 → 406.14 | 490.17 → 499.83 | 390 → 390 | 2 |
| Slot occupied by export | 403.10 → 401.70 | 491.38 → 496.39 | 390 → 390 | 2 |
| One Chat node | 565.51 → 562.49 | 720.19 → 692.97 | 526 → 526 | 4 |
| Separate Chat and Video nodes | 569.65 → 557.61 | 709.83 → 677.03 | 526 → 526 | 4 |
| Combined Chat and Video node | 564.54 → 564.07 | 702.36 → 699.38 | 526 → 526 | 4 |
| Chat replicas | 566.20 → 562.98 | 704.02 → 707.36 | 526 → 526 | 4 |

Time per operation gave p ≥ 0.114 in all eight modes. The 9.32% slowdown with an occupied slot did not recur (p=0.347). Allocated memory rose slightly, by 0.05% with Video and 0.07% with the combined Chat and Video node. Median allocation counts were unchanged.

### Additional controls for QUIC and mixed transports

Another 48 network runs verified 24 000 posts and 12 million deliveries. All nodes used QUIC. Every run checked all eight nodes, four crossings, 500 receipts for every event, and zero errors.

| Client transport | Pairs | Posts/s before → after | RPC p95, ms | All recipients p95, ms | CPU, ms/post |
| --- | ---: | ---: | ---: | ---: | ---: |
| QUIC, target 60/s | 12 | 60.00 → 60.03 | 10.89 → 11.94 | 32.43 → 32.96 | 84.57 → 86.89 |
| WS, full window | 6 | 280.50 → 290.30 | 27.87 → 26.76 | 42.34 → 40.90 | 28.19 → 27.21 |
| WebRTC, full window | 6 | 143.50 → 147.60 | 61.89 → 58.46 | 104.26 → 104.33 | 55.64 → 54.08 |

The increase in QUIC CPU cost at 60 posts/s recurred (+2.74%, p=0.006). Response p95 gave p=0.630, and p95 to all recipients gave p=0.514. In the mixed-transport runs, throughput changes between revisions did not reach p < 0.05. [All 240 additional observations](final/recheck-observations.csv), their [medians](final/recheck-medians.csv), and [benchstat](final/recheck-benchstat.txt) cover both checks.

### Number of recipients with one node

In the final measured revision, the server connects to one Chat node over QUIC. The series varies the number of Go clients and their transport to the server. The server and clients share eight Go logical processors. The node runs in a separate process with `GOMAXPROCS=1`. Each combination has six runs of 500 posts, for **27 000 posts and 5 490 000 deliveries**. Every condition verifies eight concurrent posts and one remote execution per request.

| Sessions | Client → server | Posts/s | RPC p95, ms | All recipients p95, ms | CPU, ms/post |
| ---: | --- | ---: | ---: | ---: | ---: |
| 10 | WS | 2 985.00 | 3.11 | 3.61 | 1.72 |
| 10 | WebRTC | 2 621.50 | 3.89 | 4.70 | 2.58 |
| 10 | QUIC | 2 916.50 | 3.29 | 3.93 | 2.04 |
| 100 | WS | 1 432.00 | 5.54 | 9.00 | 5.28 |
| 100 | WebRTC | 815.05 | 9.51 | 19.39 | 9.52 |
| 100 | QUIC | 1 056.50 | 6.78 | 14.36 | 7.20 |
| 500 | WS | 316.75 | 23.92 | 37.36 | 24.69 |
| 500 | WebRTC | 159.00 | 35.22 | 101.84 | 50.14 |
| 500 | QUIC | 224.10 | 26.09 | 69.36 | 35.42 |

Compared with WS, QUIC throughput was −2.29% at 10 sessions (p=0.065) and −29.25% at 500 sessions (p=0.002). WebRTC throughput was −12.18% and −49.80% respectively. At 500 sessions, the parent process made 31 109 allocations per post with WS, 62 762 with WebRTC, and 29 235 with QUIC. These measurements describe specific implementations on one host without an external network. Broadcast cost increases with the number of recipients. Adding a node to execute `Send` leaves individual delivery from server to client with the server.

The [54 individual runs](final/scale-observations.csv), [medians](final/scale-medians.csv), and [benchstat output](final/scale-benchstat.txt) also report other latency metrics and allocated memory. Use the 500-participant rows here to compare throughput with the standard transport split. Scaling from one node to eight depends on shared SQLite and network resources when the nodes run on one host.

## Historical setup and reproduction

- The [harness](https://github.com/v-grabko1999/seagull_example/blob/main/test/integration/chat_parallel_benchmark_test.go) uses Go clients, an author-based routing key, and SQLite on tmpfs. The nodes use `-capacity 1024`, with a sending window of eight requests. Clients and server share a process with `GOMAXPROCS=8`. Each of the eight nodes runs with `GOMAXPROCS=1`. CPU and memory figures cover the parent process only.
- The Linux network namespace has only loopback. Startup and migration from WS are verified before timing. The harness checks both legs, the active transport, authors, message bodies, IDs, recipients, duplicates, database row count, and SQLite integrity. In each run every client posts once and receives all 500 events. The worker used for transport comparison supports the relevant transport. The ordinary node and Wails switch to QUIC, while the browser switches to WebRTC.
- Revision order alternates and transport order rotates. The initial series recorded local Monero as `paused no_light` in Tera. For the rerun after power returned, the active miner was temporarily paused through Tera and recorded as `off`. Results can differ on other hosts, browsers, WANs, and mobile networks.
- The [592 observations](observations.csv), [medians](medians.csv), [pooled medians](pooled.csv), and [benchstat output](benchstat.txt) supplement the tables. `Stress` in benchstat means a full window of concurrent posts.

The recorded commands used two independent directories holding three sibling repositories, generated files, and local `replace` directives. Reproduce them from the archived `seagull-rpc` root on Linux with `unshare`, `ip`, Go, and Python 3.10+. Set `BENCHSTAT` to override the benchstat executable. Choose an unused output directory.

```sh
bash docs/benchmarks-architecture/measure.sh \
    "$OLD/seagull_example" "$NEW/seagull_example" "$OUT"
python3 docs/benchmarks-architecture/summarize.py "$OUT" "$OUT/results"
```

The [runner](measure.sh) builds both revisions and executes the series. The [summary script](summarize.py) fails on missing runs, RPC errors, lost nodes, or inconsistent counters.

## Delegation cost with matched storage across three generations

[BenchmarkMatched](https://github.com/v-grabko1999/seagull_example/blob/main/test/benchmarks/placement_test.go) uses real loopback WebSocket connections. The client sends sequential requests with a body of 128 bytes. Authorization, writes with `OperationID`, response reads, and validation are identical in all three builds. The RPC revisions rotate over eight rounds. The test runs all roles in one process and excludes broadcasts and the UI. It measures RAM and SQLite separately, with the SQLite file on tmpfs.

| Generation and execution | Crossings | Reverse calls | RAM, µs | SQLite, µs | SQLite p95, µs | SQLite allocations |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| G1, initial monolith | 2 | 0 | 108.84 | 419.94 | 505.65 | 234 |
| G2, monolith | 2 | 0 | 109.36 | 419.54 | 507.14 | 229 |
| G2, Chat calls back to the server | 6 | 1 | 377.03 | 730.47 | 843.26 | 486 |
| G2, separate Auth and Chat | 10 | 2 | 624.17 | 992.24 | 1 134.91 | 708 |
| G3, monolith | 2 | 0 | 108.94 | 417.98 | 493.03 | 229 |
| G3, Chat with local dependencies | 4 | 0 | 250.69 | 573.96 | 666.20 | 360 |

For one Chat node, operation time fell from G2 to G3 by **21.43% with SQLite** and **33.51% in RAM**. Relative to the G3 monolith with SQLite, the node added 156 µs (+37.32%), 131 allocations, and one more open of the shared file. In RAM, the additional 142 µs represents 130.13% of the monolith time. Moving one inexpensive sequential call to another process increases its latency. Measure concurrent throughput separately to assess the benefit of parallel execution.

The [96 measurements](final/matched-runs.csv) and [medians](final/matched.csv) include p50, p95, p99, CPU, memory, and connection count. The [earlier full-chat measurements](../benchmarks-locality.md) also include the transition from an in-memory log to SQLite, so they cannot isolate RPC overhead.

## Eight sessions in Chrome

WebRTC gave higher throughput in Chrome 159.0.8154.112 on this host. Clients used the generated TypeScript API from one page. In all 20 runs, the server communicated with one native Chat node over QUIC. Each run measured 512 posts with 128-byte bodies and eight event deliveries per post, for **10 240 posts and 81 920 deliveries**. Timings cover browser processing and exclude rendering in Vue.

| Client → server | Median posts/s | RPC p95, ms | All recipients p95, ms |
| --- | ---: | ---: | ---: |
| WebSocket | 1 183.25 | 5.50 | 9.45 |
| WebRTC | 1 651.84 | 4.50 | 6.90 |

The comparison uses ten pairs. Under these conditions, WebRTC processed 39.60% more posts/s and reduced p95 to all recipients by 26.98%. Benchstat gives p < 0.001 for each metric. The [runs](final/chrome.csv) and [statistics](final/chrome-benchstat.txt) cover both transports on the final measured revision. The study with 500 sessions used a different client, recipient and node counts, message size, and request schedule. These differences prevent attribution to either the browser or transport alone.

## Reproducing the historical follow-up checks

`OUT` is the directory produced by [measure.sh](measure.sh). The recorded commands ran from the `seagull-rpc` root with the [recheck script](recheck.py). Set `HISTORY` to the extracted [snapshots of the first two generations](../benchmarks-locality/snapshots.sha256) and choose a fresh `MATCHED` directory. Set `BENCHSTAT` to a full path if needed.

```sh
export GOMAXPROCS=8 TMPDIR=/tmp GOFLAGS=-buildvcs=false
python3 docs/benchmarks-architecture/recheck.py "$OUT"
python3 docs/benchmarks-architecture/recheck.py "$OUT" --scale
cd ../seagull_example
ROUNDS=8 BENCHTIME=950ms bash test/bench-matched.sh \
    "$HISTORY/g1/seagull-rpc" "$HISTORY/g2/seagull-rpc" "$MATCHED"
```

The first `recheck.py` invocation creates the `recheck` directory. It runs 12 pairs of 1 000 posts for each of the eight `ChatPlacement` modes, 12 pairs for QUIC at 60 posts/s, and six pairs each for WS and WebRTC clients with eight QUIC nodes. Revision order alternates. Each pair uses the binaries built by `measure.sh`.

`--scale` runs a separate `scale` series on the final measured revision with one QUIC node. The three client transports run in all six possible orders. Each order includes chats with 10, 100, and 500 sessions. This changes broadcast fan-out while holding the window at eight posts. The runner refuses to overwrite populated directories to preserve the raw results.

The separate [browser test](https://github.com/v-grabko1999/seagull_example/blob/main/test/integration/browser_delivery_test.go) requires Chrome, npm dependencies for the TypeScript SDK, a built `bin/seagull-node-chat`, and an ICE-accessible interface. Chrome could not open the DataChannel with only `lo` during these measurements. The recorded run created a `dummy` interface with no external network access inside a private namespace. The commands were run from `seagull_example`. The interface settings apply only inside `unshare`.

```sh
make headless
export SEAGULL_BROWSER_ROUNDS=10 GOMAXPROCS=8 TMPDIR=/tmp
unshare --user --map-root-user --net bash -ec '
    ip link set lo up
    ip link add room0 type dummy
    ip addr add 192.0.2.1/24 dev room0
    ip link set room0 up
    ip route add default dev room0
    exec "$@"
' browser go test -v -count=1 -timeout=20m \
    -run '^TestBrowserChatDelivery$' ./test/integration >chrome.log 2>&1
grep 'ChromeDelivery ' chrome.log
```

Verify the `go test` exit code, the `PASS` summary, and 20 lines containing `ChromeDelivery`. Pairs alternate between WS → WebRTC and WebRTC → WS. Each point uses its own server, database, node, and sessions. The timer within the [page](https://github.com/v-grabko1999/seagull_example/blob/main/test/bench-browser.mjs) starts after registration, login, migration, loading history, and 32 warm-up posts. Eight senders can each have one in-flight request. The next request starts after both the RPC response and eight confirmed event receipts. The test checks contents, author, `OperationID`, contiguous IDs per participant, absence of duplicates, unchanged active transports, 552 Chat calls on the node, and SQLite integrity.
