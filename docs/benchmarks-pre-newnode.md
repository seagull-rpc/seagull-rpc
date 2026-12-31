# Interim benchmarks before rpc.NewNode

> Historical results for the versions identified below. Links to relocated tests point to the present source tree. [Refactoring verification](refactoring.md) · [Paired measurements](benchmarks-architecture/README.md)

December 29, 2026 · [Architecture](architecture.md) · [Distribution](distribution.md) · [Verification](verification.md) · [Previous benchmarks](benchmarks.md)

> This is the first G3 series before typed profile markers. It includes 2,158 benchmark observations and 35 build and startup observations. The later report covers the final `rpc.NewNode` API in a separate series. [Build and startup data](benchmarks-locality/pre-newnode/deployment.csv) · [Final API report](benchmarks-locality.md)

For the same operation on shared SQLite, replacing callbacks with a local tree reduced time from 719.2 to 562.1 µs for a Chat node and from 988.4 to 562.1 µs relative to separate Auth and Chat. The local monolith completed the same operation in 411.4 µs. The full chat's move to durable storage increased `Send128` time on one node by 13.22% relative to the previous version. With 500 clients, additional workers gave no increase in Broadcast throughput.

[Raw repetitions](benchmarks-locality/pre-newnode/raw/) · [All metric medians](benchmarks-locality/pre-newnode/medians.csv) · [benchstat comparisons](benchmarks-locality/pre-newnode/benchstat.txt) · [pprof profiles](benchmarks-locality/pre-newnode/profiles.txt) · [Snapshot hashes](benchmarks-locality/snapshots.sha256)

## Versions compared

- **G1** is the original code. The monolith is the reference, and the application control also retains the original manual delegation path.
- **G2** placed Auth separately and used private dependencies and calls back to the server for data.
- **G3** uses local regular dependencies, delegates service roots, and makes reverse RPCs at `rpc.ServerOnly` boundaries. The chat's Send path in this series has no such boundary.

The pre-change snapshots include uncommitted files. The two previous versions were tested from copies of their working trees. This series reran G1 and G2 alongside G3 in separate runs from the original pre-development benchmark. [Previous report](benchmarks.md) · [Original raw data](benchmarks/)

### Test conditions

TERRA ran Linux 7.3.10-TERRA amd64 and Go 1.27.5 on two 14-core Xeon E5-2690 v4 processors, with 56 logical CPUs, two NUMA nodes, and 62.8 GiB RAM. The frequency governor was `performance` and the descriptor limit was 524288. Regular tests used `GOMAXPROCS=8`. In the multi-process compute test, clients and server shared two Go processors and each worker had one additional processor. CPUs were not pinned.

Monero was the only active miner on TERRA before the series. `tera mining pause monero` paused it during measurements. Checks before and after each set showed `off`. Pausing leaves XMRig resident. The script restores the initial state on exit, including on errors. Other miners were kept off.

WebSocket traffic used loopback. Most Go benchmarks used a single process for the server, clients, and nodes, with separate real connections and pools. Startup and compute scaling used separate processes. Each database used a unique file under `/tmp` on tmpfs, WAL, `busy_timeout=5000`, and one open descriptor for the main file per pool. These latency figures exclude physical SSD writes, power loss, WAN, and external databases.

Tables show medians of repetitions. p50, p95, and p99 are medians of individual run quantiles. `ns/op` divides run time by completed operations. Under concurrent load, individual latency can differ. `cpu-ns/op` covers the full measured process. `heap-B` and `goroutines` are process snapshots. `B/op` and `allocs/op` describe allocations. RSS comes from separate binary measurements. One hop is one one-way RPC transmission, excluding transport frames, events, FIN, and SQLite queries.

## Matched operation across three generations

`BenchmarkMatched` uses the same 128-byte request, permission check, write, response shape, and ID check. G2 uses its previous routes. The benchmark runs without Broadcast recipients. The script alternates the first version in each of eight rounds and runs each point for 950 ms. Counters verify every root reservation and private call. SQLite also runs `PRAGMA integrity_check`. [Benchmark](https://github.com/v-grabko1999/seagull_example/blob/main/test/benchmarks/placement_test.go) · [Previous routes](https://github.com/v-grabko1999/seagull_example/blob/main/test/benchmarks/testdata/callbacks_test.go) · [Runner](https://github.com/v-grabko1999/seagull_example/blob/main/test/bench-matched.sh)

### RAM

One author has a grant in advance. The test checks revocation and stores receipts in a locked map. This isolates placement overhead for a cheap write.

| Configuration | Hops | µs/op | RPC/s | p50, µs | p95, µs | p99, µs | B/op | Allocations/op | DB connections |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| G1 · monolith | 2 | 106.9 | 9,353 | 100.8 | 131.9 | 236.0 | 10,731 | 121 | 0 |
| G2 · monolith | 2 | 107.6 | 9,298 | 100.6 | 132.8 | 241.9 | 11,124 | 116 | 0 |
| G2 · Chat | 6 | 373.2 | 2,680 | 358.7 | 433.9 | 764.4 | 37,627 | 373 | 0 |
| G2 · Auth + Chat | 10 | 613.1 | 1,632 | 591.3 | 716.5 | 1,074.0 | 54,351 | 591 | 0 |
| G3 · monolith | 2 | 107.4 | 9,308 | 100.7 | 133.4 | 243.6 | 11,121 | 116 | 0 |
| G3 · local tree | 4 | 246.8 | 4,053 | 235.4 | 295.5 | 511.9 | 25,300 | 246 | 0 |

### SQLite

The test reads a prepared grant through `Active` and rechecks it in the short `AddMessage` transaction that records the receipt. G2 writes on the server. Delegated G3 adds a second pool for the same file on the node.

| Configuration | Hops | µs/op | RPC/s | p50, µs | p95, µs | p99, µs | B/op | Allocations/op | DB connections |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| G1 · monolith | 2 | 414.7 | 2,412 | 408.1 | 491.6 | 602.2 | 15,658 | 234 | 1 |
| G2 · monolith | 2 | 412.9 | 2,422 | 407.9 | 488.3 | 591.6 | 16,055 | 229 | 1 |
| G2 · Chat | 6 | 719.2 | 1,391 | 697.1 | 835.3 | 1,147.1 | 42,567 | 486 | 1 |
| G2 · Auth + Chat | 10 | 988.4 | 1,012 | 961.4 | 1,129.2 | 1,499.9 | 59,517 | 708 | 1 |
| G3 · monolith | 2 | 411.4 | 2,431 | 406.5 | 485.4 | 588.4 | 16,063 | 229 | 1 |
| G3 · local tree | 4 | 562.1 | 1,779 | 550.8 | 651.7 | 928.1 | 30,173 | 360 | 2 |

On RAM, G3 reduced time by 33.88% versus the six-hop path in G2 and 59.75% versus ten hops. With the same SQLite store, the gains were 21.85% and 43.13%, respectively. All four comparisons have `p < 0.001`. Delegated G3 took 129.68% longer than its own monolith with RAM and 36.63% longer with SQLite. The two monoliths, G3 and G1, showed inconclusive differences for RAM (`p=0.161`) and SQLite (`p=0.279`). These tests cover only the workload described here.

## Full application and regressions

`BenchmarkPlacementBaseline` repeats the historical client actions eight times for 700 ms. One user on WS first reads an empty history, then sends sequential publications. The timer ends at the RPC response. G1 and G2 kept the room in memory. G3 adds a local SQLite permission check, history and receipt writes, and event log processing to the handler. [Client benchmark](https://github.com/v-grabko1999/seagull_example/blob/main/test/integration/placement_baseline_test.go)

| Scenario | G1, µs | G2, µs | G3, µs |
| --- | ---: | ---: | ---: |
| Monolith · `HistoryEmpty` | 107.3 | 109.6 | 320.4 |
| Monolith · `Send128` | 132.3 | 221.8 | 407.0 |
| Gateway without nodes · `HistoryEmpty` | 108.6 | 109.6 | 320.5 |
| Gateway without nodes · `Send128` | 132.0 | 219.2 | 404.5 |
| Chat node · `HistoryEmpty` | 463.9 | 375.2 | 486.8 |
| Chat node · `Send128` | 528.9 | 513.4 | 581.3 |

From G2 to G3, empty history on the monolith took 192.37% longer and Send took 83.49% longer. On a Chat node, Send took 13.22% longer than G2 and 9.90% longer than G1. Storage, authorization rules, and event delivery all changed. Subtracting medians cannot isolate these changes.

### Profiles, saturation, and fallback

`BenchmarkChatPlacement` starts with 16 messages, a member and a guest, and a probe call before timing. The table reports `Send128` in six 950 ms repetitions. [Benchmark](https://github.com/v-grabko1999/seagull_example/blob/main/test/integration/distribution_benchmark_test.go)

| G3 placement | Hops | µs/op | RPC/s | p50, µs | p95, µs | p99, µs | B/op | Allocations/op |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Build without profiles | 2 | 397.0 | 2,519 | 383.0 | 451.9 | 768.7 | 28,509 | 389 |
| Local registry | 2 | 404.6 | 2,472 | 388.8 | 477.5 | 793.9 | 28,504 | 389 |
| Gateway without nodes | 2 | 398.1 | 2,512 | 383.8 | 460.4 | 720.3 | 28,502 | 388 |
| Video only | 2 | 410.7 | 2,435 | 393.7 | 481.4 | 770.1 | 28,500 | 389 |
| Chat | 4 | 561.5 | 1,781 | 546.4 | 634.6 | 929.4 | 44,080 | 525 |
| Separate Chat and Video | 4 | 565.0 | 1,770 | 549.1 | 642.7 | 926.2 | 44,063 | 525 |
| Combined Chat and Video | 4 | 562.4 | 1,778 | 545.3 | 637.2 | 974.4 | 44,069 | 525 |
| Two Chat nodes | 4 | 568.3 | 1,760 | 551.8 | 647.4 | 940.1 | 44,071 | 525 |
| Busy node | 2 | 401.3 | 2,492 | 386.3 | 468.2 | 721.9 | 28,506 | 389 |

The first row uses a separately generated application without `nodes`. The second uses `RegisterLocal` in a profile build. The third uses a Gateway with no connected workers. Comparisons with the first row did not reach the 0.05 significance threshold in these initial cases. With only a Video node, local Chat took 3.45% longer (`p=0.002`). Under saturation, `Chat.Export` occupies the only slot and all subsequent sends run locally without retrying delegated work.

A Video-only node, a combined node, and a second Chat node gave inconclusive differences for sequential Send relative to one Chat node. Guest `Chat.History` reserved zero node slots in every mode and took 103.8–106.7 µs/op. [All `History16`, `Export16`, and guest repetitions](benchmarks-locality/pre-newnode/raw/chat.txt)

## Depth and ServerOnly

The synthetic tree takes local steps through Go interfaces. In control scenarios it calls one or two separate private dependencies through `BindDependency`. Each repetition checks visits, reservations, and calls. A separate integration test checks generation of `RemoteRoom`, a shared server map, and traces. Each point ran six times for 350 ms, with 324 observations. [Synthetic benchmark](../cluster/local_tree_test.go) · [Integration test](../rpcgen/integration/)

| Steps | Monolith, 2 hops | Gateway without nodes, 2 | Node, 4 | Node + 1 boundary, 6 | Node + 2 boundaries, 8 |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 100.6 | 100.8 | 228.8 | 350.1 | 466.8 |
| 2 | 100.0 | 100.8 | 233.2 | 354.5 | 470.5 |
| 5 | 100.9 | 100.5 | 229.5 | 354.9 | 466.3 |
| 10 | 104.3 | 104.1 | 230.8 | 348.1 | 472.3 |
| 20 | 107.1 | 106.7 | 233.4 | 363.8 | 479.2 |
| 50 | 111.3 | 111.2 | 236.1 | 369.4 | 489.9 |

Times are in µs/op. From one to 50 steps without private calls, node time rose by 3.17% and monolith time by 10.59%. Each in-process step increments an atomic counter. Hop count stayed the same. In local modes both private dependencies run in-process. [All tree results](benchmarks-locality/pre-newnode/raw/tree.txt)

## Concurrent Chat.Send with shared SQLite and Broadcast

The benchmark opens 1, 10, 50, 100, or 500 simultaneous WS sessions in one room and varies the number of Chat nodes and routing key. A shared key sticks to one node. Author routing can send different authors to different nodes while preserving the message, log, and recipients. Hash collisions can leave some nodes idle. [Benchmark](https://github.com/v-grabko1999/seagull_example/blob/main/test/integration/chat_parallel_benchmark_test.go)

Each key and topology ran six times for 500 publications. Before timing, the harness creates users and valid tickets, restores sign-in, and authenticates nodes. Password processing and credential issuance are outside the timer. This closed-loop workload allows up to eight requests in flight, or one request for a one-client run. Authors send sequentially. Each message uses `parallel benchmark` as its text. A slot frees after the response and delivery to every client, including the sender.

Counters compare IDs in the RPC response and event, author, text, `OperationID`, and delivery exactly once to each session. After timing, the test checks the row count, `integrity_check`, and exact delegation count. The full matrix covers 150,000 publications and 19,830,000 verified deliveries. Each publication has four RPC hops with nodes or two without. Fan-out adds one client event per subscriber.

### One process with eight Go processors

Median throughput in messages per second. The last column counts workers that executed at least one request when eight were connected.

| Clients | Key | 0 nodes | 1 | 2 | 4 | 8 | Used out of 8 |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | room | 1,638.0 | 1,257.5 | 1,284.5 | 1,278.5 | 1,285.0 | 1 |
| 1 | author | 1,659.5 | 1,291.5 | 1,268.0 | 1,271.5 | 1,287.0 | 1 |
| 10 | room | 2,391.0 | 2,669.5 | 2,748.0 | 2,854.0 | 2,841.5 | 1 |
| 10 | author | 2,341.0 | 2,740.5 | 2,199.0 | 1,996.0 | 1,976.5 | 5 |
| 50 | room | 1,274.5 | 1,283.0 | 1,285.0 | 1,280.0 | 1,288.5 | 1 |
| 50 | author | 1,293.0 | 1,286.5 | 1,240.5 | 1,219.5 | 1,188.0 | 8 |
| 100 | room | 723.3 | 705.6 | 705.6 | 711.1 | 709.3 | 1 |
| 100 | author | 720.1 | 713.0 | 706.9 | 700.9 | 682.8 | 8 |
| 500 | room | 142.8 | 141.0 | 141.9 | 142.0 | 141.6 | 1 |
| 500 | author | 142.0 | 141.7 | 141.8 | 141.2 | 140.2 | 8 |

Latency is measured in milliseconds from operation start. The no-node column is the control. Other quantiles are for eight nodes. Delivery ends at the last recipient, including peers when present. The event dispatcher can deliver before the RPC response.

| Clients | Key | Delivery p99 without nodes | RPC p95 | RPC p99 | Delivery p50 | Delivery p95 | Delivery p99 |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | room | 0.87 | 0.68 | 1.02 | 0.72 | 0.86 | 1.22 |
| 1 | author | 0.86 | 0.68 | 1.03 | 0.72 | 0.86 | 1.22 |
| 10 | room | 6.79 | 4.58 | 6.07 | 2.59 | 4.88 | 6.56 |
| 10 | author | 6.98 | 14.90 | 23.35 | 2.04 | 15.22 | 23.53 |
| 50 | room | 10.51 | 4.01 | 4.99 | 6.38 | 8.44 | 9.89 |
| 50 | author | 10.71 | 6.48 | 16.74 | 6.31 | 10.57 | 19.50 |
| 100 | room | 18.65 | 6.26 | 7.67 | 11.45 | 15.13 | 17.26 |
| 100 | author | 18.48 | 8.27 | 14.41 | 11.57 | 16.97 | 23.46 |
| 500 | room | 81.58 | 27.44 | 32.77 | 57.61 | 75.97 | 85.69 |
| 500 | author | 80.15 | 27.47 | 33.31 | 57.55 | 72.06 | 85.08 |

At 500 clients, the shared key with no nodes achieved 142.8 messages/s. Eight nodes with author routing achieved 140.2 messages/s and about 70,000 individual deliveries/s. Both configurations still relied on a single SQLite writer and a single gateway for all deliveries. At 50 clients and eight nodes, delivery p99 was 19.5 ms with author keys versus 9.9 ms with one key.

## Compute benchmarks and payload size

`BenchmarkWorkload` uses a fixed budget of eight Go processors. Sequential calls omit SQLite. Times are in µs/op, six 800 ms repetitions per point. [Benchmark](../cluster/workload_benchmark_test.go)

| Payload | Monolith | Gateway without nodes | One node |
| --- | ---: | ---: | ---: |
| Empty RPC | 99.3 | 98.7 | 227.4 |
| 128 B | 106.1 | 107.3 | 244.9 |
| 1 KiB | 170.6 | 171.5 | 368.0 |
| 16 KiB | 248.5 | 251.6 | 509.8 |
| 256 KiB | 1,546.4 | 1,525.9 | 3,261.2 |
| 1 MiB | 5,597.0 | 5,665.4 | 11,928.9 |
| Stream 64 KiB | 407.7 | 407.5 | 2,094.4 |

For 128 bytes, the extra network exchange costs about 139 µs. Delegating a 64 KiB stream took 2.09 ms compared with 0.41 ms in the monolith. Logical hops do not account for stream parts or waits in both directions.

The historical synthetic `BenchmarkNestedCalls` reproduces the old route in tests. The local chain took 106.5 µs and two hops, and distributed A–B–C took 724.1 µs and 12 hops. G3 keeps regular dependencies local. [Historical routing benchmark](../cluster/legacy_route_test.go)

### Separate processes with additional CPU

`BenchmarkComputeProcesses` runs the same calculation with 16 clients. `benchCompute` sets the number of iterations. The crossover depends on CPU model. Each point ran seven times for 1.5 s. Node columns show RPC/s. The last two columns show p99 in milliseconds. Parent process Go, CPU, and memory metrics exclude child processes. [Benchmark](../cluster/process_benchmark_test.go)

| Iterations | 0 nodes | 1 | 2 | 4 | p99 without nodes | p99 with 4 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | 23,436.0 | 14,539.0 | 14,376.0 | 14,284.0 | 2.02 | 2.78 |
| 10,000 | 20,528.0 | 14,169.0 | 14,414.0 | 14,192.0 | 2.16 | 2.79 |
| 25,000 | 16,909.0 | 12,319.0 | 14,045.0 | 14,136.0 | 2.40 | 2.80 |
| 50,000 | 13,739.0 | 9,226.0 | 14,087.0 | 13,886.0 | 2.76 | 2.78 |
| 75,000 | 11,405.0 | 7,124.0 | 13,175.0 | 13,851.0 | 3.15 | 2.79 |
| 100,000 | 9,586.0 | 5,776.0 | 11,165.0 | 13,654.0 | 3.66 | 2.79 |
| 250,000 | 4,971.0 | 2,738.0 | 5,500.0 | 10,448.0 | 6.83 | 3.16 |
| 500,000 | 2,776.0 | 1,394.0 | 2,886.0 | 5,855.0 | 12.44 | 4.19 |
| 1,000,000 | 1,526.0 | 742.1 | 1,489.0 | 3,041.0 | 23.00 | 6.89 |
| 2,000,000 | 783.5 | 393.7 | 765.2 | 1,553.0 | 46.82 | 12.95 |

With four nodes and 50,000 iterations, the difference was inconclusive (`p=0.275`). Gains were 21.45% at 75,000, 110.91% at 500,000, and 98.21% at 2,000,000 iterations (`p=0.001` in all three cases). With zero iterations, throughput fell by 39.05%. Each worker adds an execution slot. Delegating transfers the work from the local handler. One single-core node can be slower for a heavy function than a server with two slots.
