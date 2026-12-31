# Cost of local dependency trees in Seagull RPC

> Historical benchmark. The measurements apply to the versions identified below. Links to relocated tests point to the present source tree. [Refactoring verification](refactoring.md) · [Paired measurements](benchmarks-architecture/README.md)

December 29, 2026 · [Architecture](architecture.md) · [Go node profiles](distribution.md) · [Verification and failures](verification.md) · [Previous report](benchmarks.md)

**Local dependency trees eliminated reverse RPCs for data. End-to-end chat publication still took longer after the other application changes.** For the same SQLite write on tmpfs, time on one Chat node fell from 725.5 to 566.5 µs (−21.92%). On ext4, 24 additional rounds with equal operation counts reduced the median from 5.399 to 5.241 ms (−2.94%). The first fixed-duration series was inconsistent. The full example moved messages and receipts from RAM to SQLite, and `Send128` on a Chat node increased from 509.0 to 582.2 µs (+14.37%).

One publication triggers 500 deliveries for a room with 500 members. Eight separate Chat nodes delivered about 145 publications/s with author-based routing. During a burst of 500 messages, all-recipient delivery p99 reached 3.43 s. In a synthetic workload with extra CPUs and 1,000,000 iterations per request, four nodes raised throughput from 1,535 to 3,034 RPC/s.

[Matched operation](#matched-operation-across-three-generations) · [Full chat](#full-application-and-regressions) · [RPC boundaries](#depth-and-serveronly) · [Concurrent publications](#concurrent-publications) · [Compute](#compute-and-payload-size) · [Binaries](#build-startup-and-connection) · [Reproduction](#reproducing-the-measurements)

[Raw repetitions](benchmarks-locality/raw/) · [All metric medians](benchmarks-locality/medians.csv) · [benchstat comparisons](benchmarks-locality/benchstat.txt) · [pprof profiles](benchmarks-locality/profiles.txt) · [Binary launches](benchmarks-locality/deployment.csv) · [Checksums](benchmarks-locality/SHA256SUMS)

## Versions compared

- **G1** is the original code, with the monolith as the baseline. The application control also retains its manual delegation path.
- **G2** placed Auth separately and used private dependencies and calls back to the server for data.
- **G3** uses static `rpc.NewNode` profiles, delegates service roots, keeps regular dependencies local, and makes reverse RPCs at `rpc.ServerOnly` boundaries. The sample Send path has no such boundary.

Snapshots from before both iterations include uncommitted changes. The first pre-change measurement ran with mining active. The archived G1 repeat, G2 results, and first local-tree series ran with mining paused. The tables below use separate runs of all three generations under the same conditions and exclude measurements from before the marker and queue changes. [Snapshot hashes](benchmarks-locality/snapshots.sha256) · [Initial run](benchmarks/before-initial.txt) · [G1 repeat](benchmarks/before.txt) · [G2 results](benchmarks/after.txt) · [First local-tree series](benchmarks-pre-newnode.md)

### Test conditions

TERRA used Linux 7.3.10-TERRA amd64, Go 1.27.5, and Node.js 24.21.0. The machine had two 14-core Xeon E5-2690 v4 processors, 56 logical CPUs, two NUMA nodes, 62.8 GiB RAM, the `performance` frequency governor, and an open-file limit of 524288. Tests usually used `GOMAXPROCS=8`. Each separate node process used its own `GOMAXPROCS=1` in addition to the parent process. CPUs were not pinned. [Host settings](benchmarks-locality/environment.txt)

The main series collected 2,991 measurements in 472 groups and 31 files from 02:10:31 to 03:25:51 UTC, plus 35 binary launches. The additional 24 rounds ran from 03:26:24 to 03:34:00 UTC and collected 288 measurements across 12 groups. Monero was the only active miner before both series. It was paused with cleanup on exit and errors. All 73 checks in the main series and 72 checks in the additional series reported `off`.

The main measurement script exited with 0. The first verification shell after restoration exited with 1 because Monero still reported `wait` after eight seconds. A subsequent check showed `on` at 11.81 kH/s before the additional series. The second shell allowed up to 90 seconds and completed successfully. An independent check at 03:34:58 UTC showed 11.69 kH/s. The `tera` and `xmrig` services were active, and Zano and MoneroOcean remained disabled.

Secure WebSockets ran on loopback. Most Go benchmarks shared one process among clients, server, and nodes, using separate connections and pools. Binary startup, additional-CPU compute, and separate Chat processes were measured independently. Each database used a unique file on tmpfs under `/tmp`. The ext4 control used another temporary directory on local NVMe and included the OS page cache. SQLite used WAL, `busy_timeout=5000`, and one connection per pool. These measurements cover local storage and loopback only and do not measure recovery from power loss.

Tables show medians, with percentages calculated before rounding. p50, p95, and p99 are medians of individual run quantiles. `ns/op` divides elapsed benchmark time by completed operations. An individual concurrent request can take much longer. `cpu-ns/op` covers the measured process. `heap-B` and `goroutines` are process snapshots. `B/op` and `allocs/op` count allocations. RSS comes from separate launch measurements. One hop is an RPC transmission in one direction. Events, SQL queries, control frames, and FIN are excluded.

benchstat reports spread and p-values for each comparison. `p<0.001` corresponds to the rounded output `p=0.000`. The configuration comparisons use unadjusted p-values. Small differences near the significance threshold need independent confirmation. [benchstat output](benchmarks-locality/benchstat.txt)

## Matched operation across three generations

`BenchmarkMatched` uses the same 128-byte request, authorization check, write, response shape, and ID check. G2 uses its previous routes. The experiment runs without Broadcast recipients. The script alternates the first version in each of eight rounds and runs each point for 950 ms. Counters check every root reservation and private call. SQLite also runs `PRAGMA integrity_check`. [Benchmark](https://github.com/v-grabko1999/seagull_example/blob/main/test/benchmarks/placement_test.go) · [G2 routes](https://github.com/v-grabko1999/seagull_example/blob/main/test/benchmarks/testdata/callbacks_test.go) · [Runner](https://github.com/v-grabko1999/seagull_example/blob/main/test/bench-matched.sh)

### RAM

The author is authorized in advance. The test checks for revocation and stores receipts in one locked map. This isolates placement cost for a cheap write.

| Configuration | Hops | µs/op | RPC/s | p50, µs | p95, µs | p99, µs | B/op | Allocations/op | DB connections |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| G1 · monolith | 2 | 107.1 | 9,337 | 100.9 | 132.8 | 241.8 | 10,731 | 121 | 0 |
| G2 · monolith | 2 | 108.1 | 9,252 | 101.5 | 132.6 | 244.5 | 11,131 | 116 | 0 |
| G2 · Chat | 6 | 373.9 | 2,674 | 359.5 | 436.5 | 764.6 | 37,631 | 373 | 0 |
| G2 · Auth and Chat | 10 | 610.7 | 1,638 | 591.7 | 707.9 | 1,090.7 | 54,261 | 591 | 0 |
| G3 · monolith | 2 | 107.6 | 9,293 | 100.5 | 135.0 | 245.0 | 11,126 | 116 | 0 |
| G3 · Chat | 4 | 247.4 | 4,043 | 235.9 | 295.7 | 529.0 | 25,309 | 246 | 0 |

Time per operation with one Chat node fell **33.85%** relative to G2, and **59.50%** relative to G2 with separate Auth. Delegating this cheap request in G3 still takes 2.30 times as long as running it locally.

### SQLite

Each version checks the same grant and atomically writes the message and receipt. G2 uses one connection when fetching data through the server. Delegated G3 opens one connection on the server and one on the node. Only the root RPC crosses between them.

| Configuration | Hops | µs/op | RPC/s | p50, µs | p95, µs | p99, µs | B/op | Allocations/op | DB connections |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| G1 · monolith | 2 | 413.4 | 2,419 | 408.6 | 486.1 | 605.3 | 15,660 | 234 | 1 |
| G2 · monolith | 2 | 415.8 | 2,405 | 409.3 | 493.8 | 594.2 | 16,059 | 229 | 1 |
| G2 · Chat | 6 | 725.5 | 1,379 | 704.9 | 846.6 | 1,154.4 | 42,568 | 486 | 1 |
| G2 · Auth and Chat | 10 | 985.8 | 1,015 | 961.8 | 1,127.5 | 1,487.6 | 59,533 | 708 | 1 |
| G3 · monolith | 2 | 415.6 | 2,406 | 410.5 | 493.9 | 592.9 | 16,068 | 229 | 1 |
| G3 · Chat | 4 | 566.5 | 1,766 | 554.6 | 663.1 | 887.9 | 30,166 | 360 | 2 |

G3 reduced median time by **21.92%** relative to G2 with one Chat node and **42.54%** relative to G2 with separate Auth. Delegation adds 150.9 µs (+36.31%) relative to local G3. Both G2 comparisons and the G3 delegation cost have `p<0.001`. Local G3 changed by +0.53% relative to G1 and −0.05% relative to G2.

The same operation on tmpfs also measured test-process costs. In G2 with separate Auth, the call to the Auth node adds two hops.

| Configuration | Reverse RPCs | CPU, µs/op | Go heap, MiB | Goroutines |
| --- | ---: | ---: | ---: | ---: |
| G1 · monolith | 0 | 499.5 | 1.82 | 23.0 |
| G2 · monolith | 0 | 506.4 | 2.01 | 23.0 |
| G2 · Chat | 1 | 922.4 | 1.79 | 42.0 |
| G2 · Auth and Chat | 2 | 1,271.8 | 1.83 | 61.0 |
| G3 · monolith | 0 | 507.9 | 2.45 | 23.0 |
| G3 · Chat | 0 | 709.3 | 1.78 | 43.0 |

### SQLite on ext4

| Configuration | Hops | µs/op | RPC/s | p50, µs | p95, µs | p99, µs | B/op | Allocations/op | DB connections |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| G1 · monolith | 2 | 3,213.5 | 416 | 3,146.4 | 3,406.7 | 3,561.9 | 15,717 | 234 | 1 |
| G2 · monolith | 2 | 3,255.2 | 407 | 3,223.2 | 3,553.2 | 3,699.5 | 16,077 | 229 | 1 |
| G2 · Chat | 6 | 3,557.7 | 358 | 3,528.0 | 3,830.3 | 3,978.9 | 42,538 | 486 | 1 |
| G2 · Auth and Chat | 10 | 2,302.1 | 437 | 2,095.0 | 2,411.5 | 2,840.2 | 59,501 | 707 | 1 |
| G3 · monolith | 2 | 4,795.3 | 209 | 4,779.2 | 4,944.8 | 5,101.8 | 16,055 | 229 | 1 |
| G3 · Chat | 4 | 5,029.0 | 199 | 4,953.9 | 5,257.0 | 5,424.8 | 30,176 | 360 | 2 |

On ext4, G3 changed by +41.36% relative to G2 Chat and +118.45% relative to G2 with separate Auth. The overall G3 medians on the node and server differ by 233.8 µs (+4.87%).

### Why the ext4 measurement needed a repeat

Timing shifted sharply in all generations across eight equal-duration rounds. Local G1 took 1.50–1.60 ms/op in the first four rounds and 4.82–5.30 ms/op in the last four. The overall medians are sensitive to how many fast and slow samples fall in each group. The G3 Chat versus G2 Chat ratio of medians was +41.36%, although G3 was faster in five of eight paired rounds. Median RPC/s and ns/op need not be reciprocals in this distribution. [Eight rounds](benchmarks-locality/rounds.csv)

The additional control used exactly 500 operations per configuration across 24 rounds. It rotated the order so each generation started first eight times. That adds 72,000 SQLite writes and 72,000 RAM calls in the control without Broadcast. All repetitions were retained, including slow runs. The following figures cover SQLite. [Additional measurements](benchmarks-locality/fixed/raw/)

| Configuration | Hops | µs/op | RPC/s | p50, µs | p95, µs | p99, µs | B/op | Allocations/op | DB connections |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| G1 · monolith | 2 | 5,079.4 | 197 | 4,992.0 | 5,479.7 | 5,669.9 | 15,792 | 234 | 1 |
| G2 · monolith | 2 | 5,065.0 | 197 | 4,977.7 | 5,453.2 | 5,739.5 | 16,116 | 229 | 1 |
| G2 · Chat | 6 | 5,399.1 | 185 | 5,318.8 | 5,878.8 | 6,106.5 | 42,580 | 486 | 1 |
| G2 · Auth and Chat | 10 | 5,728.1 | 175 | 5,646.8 | 6,193.3 | 6,485.1 | 59,530 | 708 | 1 |
| G3 · monolith | 2 | 5,057.8 | 198 | 4,949.9 | 5,409.4 | 5,646.2 | 16,169 | 229 | 1 |
| G3 · Chat | 4 | 5,240.5 | 191 | 5,126.1 | 5,663.8 | 5,930.4 | 30,236 | 360 | 2 |

The paired analysis computes time differences and percentages **within each round** before taking medians and linearly interpolated quartiles. A negative change means the first configuration was faster. [First eight rounds](benchmarks-locality/paired.csv) · [All 24 additional rounds](benchmarks-locality/fixed/rounds.csv) · [Difference summary](benchmarks-locality/fixed/paired.csv) · [Separate benchstat](benchmarks-locality/fixed/benchstat.txt) · [Analysis script](benchmarks-locality/paired.mjs)

| Time comparison | Repetitions | Q1 | Median | Q3 | Median difference, µs | Faster in rounds |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| G3 Chat versus G2 Chat | 8 × 950 ms | −8.29% | −4.58% | +44.53% | −134.4 | 5 out of 8 |
| G3 Chat versus G2 Chat | 24 × 500 | −5.65% | −3.93% | −1.72% | −213.5 | 20 out of 24 |
| G3 Chat versus G2 Auth and Chat | 8 × 950 ms | −18.08% | −8.47% | +28.76% | −392.0 | 6 out of 8 |
| G3 Chat versus G2 Auth and Chat | 24 × 500 | −10.17% | −9.29% | −6.61% | −530.9 | 22 out of 24 |
| G3 local versus G1 local | 8 × 950 ms | −2.35% | +1.03% | +4.80% | 15.3 | 4 out of 8 |
| G3 local versus G1 local | 24 × 500 | −3.48% | −1.56% | +2.44% | −78.8 | 14 out of 24 |
| G3 Chat versus G3 local | 8 × 950 ms | −0.86% | +10.88% | +13.03% | 178.0 | 3 out of 8 |
| G3 Chat versus G3 local | 24 × 500 | +2.43% | +3.47% | +6.14% | 167.4 | 4 out of 24 |

In the first series, differences between G3 Chat and G2 Chat (`p=0.574`) and G2 Auth plus Chat (`p=0.505`) were inconclusive. In the additional series, the ratio of overall medians was −2.94% versus G2 Chat and −8.51% versus G2 Auth plus Chat (both `p<0.001`). Local G3 and G1 differed little (`p=0.247`). G3 Chat remained slower than local G3 in 20 of 24 rounds despite the shorter path.

Paired comparisons reduce the effect of gradual host changes. Tests still run sequentially within each round, so sudden changes can affect the pairing. The tmpfs gain does not establish a fixed percentage improvement on disk.

## Full application and regressions

The client control repeats the first series. One user over WS reads an empty history or sends 128 bytes with a fresh `OperationID`. Each point has eight 700 ms repetitions. G1 and G2 kept Room in server memory. G3 uses SQLite for messages and receipts. The full implementation also changed authorization and fan-out. This table measures all client-visible costs together. The matched test above isolates reverse RPCs. [Client control](https://github.com/v-grabko1999/seagull_example/blob/main/test/integration/placement_baseline_test.go)

| Mode | Method | G1, µs | G2, µs | G3, µs | G3 versus G2 | Allocations G1 → G2 → G3 |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Local | `HistoryEmpty` | 107.5 | 110.1 | 322.5 | +193.04% | 114 → 106 → 160 |
| Local | `Send128` | 128.9 | 219.9 | 411.3 | +87.01% | 249 → 263 → 389 |
| Gateway without nodes | `HistoryEmpty` | 108.5 | 108.9 | 322.0 | +195.65% | 116 → 106 → 160 |
| Gateway without nodes | `Send128` | 130.8 | 217.5 | 405.9 | +86.57% | 251 → 264 → 389 |
| Chat node | `HistoryEmpty` | 468.1 | 372.2 | 478.9 | +28.65% | 463 → 337 → 284 |
| Chat node | `Send128` | 531.5 | 509.0 | 582.2 | +14.37% | 630 → 525 → 525 |

Relative to G2, G3 increased local empty history time by **193.04%** and `Send128` by **87.01%**. With a Chat node, publishing was **14.37%** slower than G2 and **9.54%** slower than G1. All three comparisons with G2 have `p<0.001`. The matched-store improvement covered only part of the sample's changes. Subtracting medians cannot isolate the cost of each change.

### Profiles, saturation, and local fallback

`BenchmarkChatPlacement` starts with 16 messages in the room, a member and a guest connected, and a probe call. The table shows six 950 ms repetitions of `Send128` through the RPC response. The concurrent series measures all-recipient delivery separately. [Benchmark](https://github.com/v-grabko1999/seagull_example/blob/main/test/integration/distribution_benchmark_test.go) · [Concurrent series](#concurrent-publications)

| Configuration | Hops | µs/op | RPC/s | p50, µs | p95, µs | p99, µs | B/op | Allocations/op |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Build without profiles | 2 | 401.1 | 2,493 | 385.4 | 472.6 | 739.2 | 28,542 | 390 |
| Local registry | 2 | 404.4 | 2,473 | 387.4 | 477.4 | 737.4 | 28,547 | 390 |
| Gateway without nodes | 2 | 402.2 | 2,487 | 386.0 | 482.2 | 737.9 | 28,540 | 390 |
| Video only | 2 | 403.9 | 2,476 | 386.7 | 481.2 | 708.9 | 28,540 | 390 |
| Chat | 4 | 559.2 | 1,789 | 543.0 | 638.7 | 925.7 | 44,112 | 526 |
| Separate Chat and Video | 4 | 556.0 | 1,799 | 539.7 | 629.8 | 916.7 | 44,097 | 526 |
| Combined Chat and Video | 4 | 554.5 | 1,804 | 538.5 | 630.2 | 944.8 | 44,104 | 526 |
| Two Chat nodes | 4 | 562.7 | 1,777 | 546.3 | 638.7 | 949.2 | 44,099 | 526 |
| Busy node | 2 | 402.9 | 2,482 | 384.7 | 474.0 | 730.1 | 28,544 | 390 |

The first row uses a separately generated application with no `NewNode` declarations. The second uses local registration in a build with profiles. The third uses the ordinary Gateway without workers. The last uses a `chat-video` node with capacity 1. An open `Chat.Export` holds its only slot and the server handles subsequent calls locally.

Relative to the separate monolith build, median `Send128` changed by **+0.26%** with node support and no connected workers (`p=0.937`), and by +0.44% with the node busy (`p=0.818`). These increases are inconclusive. Every local mode recorded 390 allocations per call. `Export16` increased by +5.13% without connected workers (`p=0.009`) and +5.88% with all slots occupied (`p=0.004`). The local registry in the profile build also showed +6.96% for export, so the control does not isolate the Gateway check as the sole cause.

A free Chat node increased sequential `Send128` time by 39.41% relative to the monolith, and the combined Chat and Video node by 38.23%. The combined node differed from Chat alone by −0.85% (`p=0.041`, six repetitions). Two Chat nodes versus one gave `p=0.699`. This small effect does not justify choosing a profile on the strength of one call's speed.

With one Chat node, `Send128` took 487.7 µs and six hops in G2, and 559.2 µs and four hops in G3 (+14.68% in elapsed time). Moving Auth out in G2 took ten hops regardless of worker composition. Separate Auth and Chat took 743.0 µs, and placing both on one node took 742.0 µs. Auth belongs to the local tree in G3. The raw labels `both` and `separate` refer to Chat and Video in G3 and Auth and Chat in G2.

### Authorization, history, and export

Times are in µs/op. Guest `Chat.History` returns 401 before worker selection. The last column counts hops for an RPC with an available Chat node. Stream frames travel separately.

| Method | Without profiles, µs | Without nodes, µs | Chat, µs | Combined node, µs | All slots occupied, µs | Hops with Chat node |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `Guest` | 102.5 | 102.4 | 102.8 | 101.7 | 102.5 | 2 |
| `History16` | 507.0 | 504.5 | 764.5 | 762.7 | 501.4 | 4 |
| `Export16` | 729.9 | 767.3 | 2,137.6 | 2,095.2 | 772.9 | 4 |
| `Send128` | 401.1 | 402.2 | 559.2 | 554.5 | 402.9 | 4 |

The private policy test invokes `Auth.Check` directly with a valid grant. After the timer, it revokes that grant and checks that a subsequent node call is denied. The local admission benchmark measures active-session validation without a database query. `PostingAllowed` is a direct SQLite read control outside the normal `Send` path. Each operation ran eight times for 350 ms. [Private policy](https://github.com/v-grabko1999/seagull_example/blob/main/test/integration/auth_benchmark_test.go) · [Local admission](https://github.com/v-grabko1999/seagull_example/blob/main/internal/modules/identity/identity_test.go)

| Separate measurement | ns/op | B/op | Allocations/op |
| --- | ---: | ---: | ---: |
| Minimal policy, direct call | 7.3 | 0 | 0 |
| Same policy through a Go interface | 17.1 | 0 | 0 |
| Local admission for an active session | 159.8 | 0 | 0 |
| Read posting permission from SQLite | 23,024.5 | 900 | 25 |
| Private Auth.Check with server DB | 51,775.5 | 1,309 | 27 |
| Private Auth.Check with node DB | 53,186.5 | 1,308 | 27 |

G2's `BenchmarkAuthCheck` used the separate test method `Bench.Check` with an in-memory decision. Local WS took 99.7 µs and two hops. The remote path took 351.8 µs and six hops. Auth is private in G3. Comparing those results directly with the SQLite check would conflate the call path and data source.

### CPU and memory during Send128

These runs create workers inside the benchmark process, so CPU, goroutine counts, and heap include clients, server, and nodes together. The test reads goroutine counts and heap after stopping the timer. GC and event queues affect these values. RSS for separate processes is reported elsewhere.

| Mode | CPU µs/op | Go heap, MiB | Goroutines | B/op | Allocations/op |
| --- | ---: | ---: | ---: | ---: | ---: |
| Without profiles | 749.2 | 4.58 | 55.0 | 28,542 | 390 |
| Local registry | 760.0 | 4.11 | 55.0 | 28,547 | 390 |
| Gateway without nodes | 750.1 | 4.43 | 57.0 | 28,540 | 390 |
| Video only | 755.5 | 4.47 | 74.0 | 28,540 | 390 |
| Chat | 957.0 | 6.99 | 74.0 | 44,112 | 526 |
| Separate Chat and Video | 952.0 | 7.04 | 90.5 | 44,097 | 526 |
| Combined Chat and Video | 946.7 | 6.77 | 74.0 | 44,104 | 526 |
| Two Chat nodes | 965.0 | 6.82 | 91.0 | 44,099 | 526 |
| Busy node | 754.0 | 4.78 | 84.0 | 28,544 | 390 |

## Depth and ServerOnly

The local-tree test compares matching chains of typed Go calls ending with zero, one, or two private operations. There are three modes and three private-operation counts at each depth, for 54 combinations with six 350 ms repetitions. The table shows µs/op for five configurations. The number next to each configuration is the number of actual one-way RPC hops. [Local-tree test](../cluster/local_tree_test.go)

| Steps | Monolith, 2 | Gateway without nodes, 2 | Node, 4 | Node and 1 RPC, 6 | Node and 2 RPC, 8 |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1 | 100.9 | 100.2 | 235.3 | 356.1 | 469.6 |
| 2 | 100.1 | 100.8 | 232.2 | 349.8 | 468.1 |
| 5 | 100.8 | 101.5 | 230.3 | 352.8 | 472.0 |
| 10 | 104.2 | 104.3 | 227.4 | 352.5 | 470.2 |
| 20 | 104.8 | 105.0 | 232.9 | 362.4 | 478.9 |
| 50 | 110.8 | 112.3 | 239.3 | 371.7 | 489.8 |

Hop count was independent of chain length. With local execution, private operations run in-process. On a node, each server-side dependency call adds two hops. The test checks steps and boundaries in all 324 measurements. A separate functional test verified tracing and generated an adapter for a concrete `Room` implementation using `rpc.ServerOnly`. [Adapter generation test](../rpcgen/integration/integration_test.go)

On a node without a reverse RPC, time rose from 235.3 to 239.3 µs between one and 50 steps, with 215 allocations in both cases. The local chain rose from 100.9 to 110.8 µs, with 98 allocations in both cases. Local steps execute Go code and increment a counter. One ServerOnly call at depth one raised time from 235.3 to 356.1 µs.

## Concurrent publications

`BenchmarkChatSendParallel` and `BenchmarkChatSendProcesses` open real WS sessions for 1, 10, 50, 100, or 500 participants in one room. Both compare a common room key and separate author keys with the same store, room, and recipients. Columns 0 to 8 show **completed publications per second** for that many Chat nodes. The last column shows how many of eight nodes did work. Multiple keys can pick the same node. [Concurrent benchmarks](https://github.com/v-grabko1999/seagull_example/blob/main/test/integration/chat_parallel_benchmark_test.go)

Each key and topology ran six times for 500 publications. Before timing, test users and tickets are created, clients restore sign-in, and nodes authenticate. The request index selects the author, and each `OperationID` is unique in the database. Message text is `parallel benchmark`. A slot is released after the RPC response and delivery to every client, including the sender. Request arrival depends on previous requests completing.

The benchmark checks matching IDs in responses and events, author, text, `OperationID`, and one delivery per connected client. After timing, it checks row counts, `PRAGMA integrity_check`, and exact reservation counts. Each of three full matrices yielded 150,000 publications and 19,830,000 deliveries. The ext4 series added 36,000 publications and 1,980,000 deliveries. In total, it verified **486,000 publications and 61,470,000 deliveries**, of which 60,984,000 went to peers. Setup and profiling are excluded. Each publication made four RPC hops with nodes and two without nodes. Fan-out creates one event per subscriber.

### Eight Go processors for the full test

Clients, gateway, and workers share a process with at most eight requests in flight. Each worker has a separate SQLite pool and a real network connection.

| Clients | Key | 0 | 1 | 2 | 4 | 8 | Used out of 8 |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | room | 1,652.0 | 1,288.5 | 1,301.5 | 1,297.0 | 1,284.5 | 1.0 |
| 1 | author | 1,681.5 | 1,298.0 | 1,287.0 | 1,272.5 | 1,285.5 | 1.0 |
| 10 | room | 2,399.5 | 2,714.5 | 2,842.0 | 2,767.5 | 2,840.5 | 1.0 |
| 10 | author | 2,384.5 | 2,751.5 | 2,266.5 | 1,975.0 | 1,960.5 | 5.0 |
| 50 | room | 1,313.5 | 1,337.5 | 1,332.5 | 1,321.0 | 1,326.5 | 1.0 |
| 50 | author | 1,320.5 | 1,329.0 | 1,297.5 | 1,258.0 | 1,214.5 | 8.0 |
| 100 | room | 732.0 | 737.3 | 728.8 | 729.2 | 730.9 | 1.0 |
| 100 | author | 748.7 | 729.3 | 731.8 | 718.5 | 702.5 | 8.0 |
| 500 | room | 146.8 | 145.2 | 145.3 | 145.8 | 145.5 | 1.0 |
| 500 | author | 146.9 | 145.3 | 144.9 | 144.8 | 144.3 | 8.0 |

The following figures cover the entire single-process system using author-based routing.

| Clients | Nodes | CPU ms/op | B/op | Allocations/op | Go heap, MiB | Goroutines | Events/s |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 0 | 0.81 | 24,453 | 392 | 2.45 | 34.0 | 1,682 |
| 1 | 8 | 1.08 | 36,543 | 526 | 2.55 | 170.0 | 1,286 |
| 10 | 0 | 1.87 | 97,612 | 1,361 | 2.62 | 196.0 | 23,846 |
| 10 | 8 | 2.11 | 109,752 | 1,502 | 3.82 | 332.0 | 19,605 |
| 50 | 0 | 5.68 | 422,258 | 5,691 | 7.62 | 916.0 | 66,025 |
| 50 | 8 | 5.94 | 434,197 | 5,823 | 8.60 | 1,052.0 | 60,721 |
| 100 | 0 | 10.42 | 827,470 | 11,092 | 13.13 | 1,816.0 | 74,871 |
| 100 | 8 | 10.82 | 839,483 | 11,224 | 14.32 | 1,952.0 | 70,254 |
| 500 | 0 | 54.23 | 4,069,821 | 54,302 | 61.43 | 9,016.0 | 73,453 |
| 500 | 8 | 54.98 | 4,081,821 | 54,435 | 53.41 | 9,152.0 | 72,171 |

With 500 participants in one process, author-based routing exercised all eight nodes. Throughput went from 146.90 to 144.35 publications/s, and all-recipient p99 went from 76.77 to 83.23 ms. A single room with a shared key used one of eight nodes because the key stays on one worker.

### Separate node binaries

Clients and server share `GOMAXPROCS=8`. Each node is a separate `seagull-node-chat` process with its own credential, SQLite connection, and `GOMAXPROCS=1`. Up to eight requests run concurrently. Go CPU and memory metrics in this raw output cover only the parent process.

| Clients | Key | 0 | 1 | 2 | 4 | 8 | Used out of 8 |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | room | 1,658.5 | 1,157.0 | 1,172.5 | 1,147.5 | 1,153.0 | 1.0 |
| 1 | author | 1,656.0 | 1,139.5 | 1,182.5 | 1,114.5 | 1,118.5 | 1.0 |
| 10 | room | 2,393.5 | 3,102.5 | 3,060.5 | 3,107.5 | 2,999.5 | 1.0 |
| 10 | author | 2,433.5 | 3,073.0 | 2,122.0 | 1,896.0 | 1,804.5 | 5.0 |
| 50 | room | 1,328.5 | 1,389.5 | 1,406.0 | 1,377.0 | 1,387.0 | 1.0 |
| 50 | author | 1,358.5 | 1,408.5 | 1,363.5 | 1,333.0 | 1,285.0 | 8.0 |
| 100 | room | 744.6 | 757.6 | 753.7 | 742.8 | 744.3 | 1.0 |
| 100 | author | 742.8 | 755.5 | 743.9 | 736.0 | 737.4 | 8.0 |
| 500 | room | 146.3 | 145.6 | 145.8 | 145.8 | 145.6 | 1.0 |
| 500 | author | 146.8 | 145.5 | 145.5 | 145.0 | 145.2 | 8.0 |

Author-key latency is in milliseconds from the start of Send. **RPC** ends at the response. **Recipient** ends at one peer's handler. **All** ends at the last event handled, including the author's copy. The one-client case has no peer sample. Responses and events can arrive in either order.

| Clients | Nodes | RPC p50 | p95 | p99 | Recipient p50 | p95 | p99 | All recipients p50 | p95 | p99 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 0 | 0.42 | 0.50 | 0.67 | — | — | — | 0.56 | 0.65 | 0.86 |
| 1 | 8 | 0.64 | 0.84 | 1.05 | — | — | — | 0.84 | 1.07 | 1.33 |
| 10 | 0 | 1.76 | 4.07 | 5.44 | 2.93 | 5.21 | 6.57 | 3.12 | 5.44 | 6.75 |
| 10 | 8 | 1.88 | 15.29 | 28.14 | 2.17 | 15.72 | 28.49 | 2.25 | 15.72 | 28.49 |
| 50 | 0 | 1.37 | 3.40 | 4.50 | 3.39 | 6.48 | 7.83 | 6.00 | 8.61 | 9.83 |
| 50 | 8 | 2.11 | 9.42 | 25.27 | 3.36 | 10.56 | 29.07 | 5.41 | 12.13 | 29.09 |
| 100 | 0 | 1.91 | 4.85 | 5.98 | 4.96 | 11.01 | 13.45 | 10.98 | 15.64 | 17.86 |
| 100 | 8 | 2.80 | 6.80 | 10.62 | 5.35 | 11.15 | 14.14 | 10.96 | 14.99 | 19.15 |
| 500 | 0 | 7.96 | 20.25 | 23.67 | 18.73 | 44.00 | 56.72 | 55.92 | 68.52 | 79.61 |
| 500 | 8 | 10.77 | 24.15 | 29.38 | 21.99 | 46.13 | 58.35 | 56.20 | 69.41 | 80.75 |

For ten participants with a common key, a separate Chat node raised median throughput from 2,393.5 to 3,102.5 publications/s (+29.62%, `p=0.002`). With author-based routing, five of eight nodes did work and all-recipient p99 increased from 6.75 ms without a node to 28.49 ms. At 500 participants, throughput was 146.85 without nodes and 145.20 with eight, or 73,421 and 72,599 processed events/s, respectively. The throughput difference was −1.12% (`p=0.013`), and the all-recipient p99 difference of 79.61 versus 80.75 ms was inconclusive (`p=0.394`). All processes share one SQLite writer and each event passes through one gateway for fan-out.

### Burst from all participants

The same binaries now use one slot per active session. At 500 clients, each author starts one request. Smaller rooms repeat until there are 500 operations. This sets an upper bound on concurrency. The OS and Go do not guarantee simultaneous goroutine starts.

| Clients | Key | 0 | 1 | 2 | 4 | 8 | Used out of 8 |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | room | 1,642.0 | 1,173.0 | 1,166.0 | 1,162.0 | 1,162.0 | 1.0 |
| 1 | author | 1,662.5 | 1,181.5 | 1,166.0 | 1,168.0 | 1,165.0 | 1.0 |
| 10 | room | 2,542.0 | 3,066.0 | 3,102.0 | 3,096.5 | 3,061.0 | 1.0 |
| 10 | author | 2,433.0 | 3,097.0 | 2,302.5 | 2,023.0 | 1,926.0 | 5.0 |
| 50 | room | 1,345.5 | 1,351.5 | 1,386.0 | 1,373.5 | 1,371.0 | 1.0 |
| 50 | author | 1,349.5 | 1,379.0 | 1,358.0 | 1,363.0 | 1,343.5 | 8.0 |
| 100 | room | 726.1 | 754.0 | 747.4 | 732.0 | 739.5 | 1.0 |
| 100 | author | 736.1 | 745.3 | 734.1 | 729.1 | 734.0 | 8.0 |
| 500 | room | 144.3 | 145.2 | 145.3 | 146.0 | 145.4 | 1.0 |
| 500 | author | 143.5 | 145.1 | 145.3 | 145.3 | 145.7 | 8.0 |

Author-key latency in milliseconds.

| Clients | Nodes | RPC p50 | p95 | p99 | Recipient p50 | p95 | p99 | All recipients p50 | p95 | p99 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 0 | 0.42 | 0.49 | 0.66 | — | — | — | 0.56 | 0.64 | 0.87 |
| 1 | 8 | 0.63 | 0.73 | 0.96 | — | — | — | 0.82 | 0.94 | 1.24 |
| 10 | 0 | 2.20 | 5.14 | 7.19 | 3.61 | 6.72 | 8.50 | 3.87 | 7.01 | 8.77 |
| 10 | 8 | 2.09 | 18.45 | 34.87 | 2.37 | 18.66 | 35.18 | 2.44 | 18.66 | 35.18 |
| 50 | 0 | 1.55 | 10.62 | 17.76 | 18.25 | 36.26 | 44.64 | 37.66 | 43.82 | 54.06 |
| 50 | 8 | 2.81 | 22.69 | 61.99 | 18.26 | 41.58 | 82.43 | 36.67 | 50.45 | 90.68 |
| 100 | 0 | 2.70 | 29.65 | 39.24 | 94.98 | 135.61 | 153.38 | 140.86 | 155.33 | 181.97 |
| 100 | 8 | 4.02 | 47.91 | 98.06 | 96.87 | 142.32 | 202.93 | 140.03 | 163.04 | 229.43 |
| 500 | 0 | 114.67 | 190.78 | 197.08 | 1,796.15 | 3,320.11 | 3,453.44 | 1,950.00 | 3,476.28 | 3,481.91 |
| 500 | 8 | 116.83 | 214.22 | 218.30 | 1,747.79 | 3,267.31 | 3,400.87 | 1,890.08 | 3,418.16 | 3,429.82 |

With author keys, 500 participants, and eight nodes, RPC p99 rose from 29.38 to 218.30 ms. Peer delivery p99 rose from 58.35 to 3,400.87 ms and all-recipient p99 from 80.75 to 3,429.82 ms. Throughput stayed around 145 publications/s. A 500-message burst queues 250,000 deliveries even if authors have already received responses. Bounding latency requires regulating fan-out load, beyond merely adding Chat nodes.

### SQLite on ext4 with separate processes

This control covers 10 and 100 participants with eight concurrent requests. The first table lists publications per second for both key types. The second shows author-key latency in milliseconds.

| Clients | Key | 0 | 1 | 8 | Used out of 8 |
| --- | --- | ---: | ---: | ---: | ---: |
| 10 | room | 203.9 | 205.6 | 305.1 | 1.0 |
| 10 | author | 200.6 | 204.2 | 157.3 | 5.0 |
| 100 | room | 197.6 | 198.8 | 201.6 | 1.0 |
| 100 | author | 200.8 | 200.6 | 151.8 | 8.0 |

| Clients | Nodes | RPC p50 | p95 | p99 | Recipient p50 | p95 | p99 | All recipients p50 | p95 | p99 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 10 | 0 | 27.72 | 58.66 | 78.89 | 37.39 | 70.74 | 93.10 | 37.54 | 70.76 | 93.10 |
| 10 | 1 | 33.14 | 78.53 | 101.79 | 35.29 | 83.11 | 106.47 | 35.34 | 83.11 | 106.47 |
| 10 | 8 | 23.86 | 182.14 | 290.90 | 24.21 | 182.45 | 291.22 | 24.28 | 182.45 | 291.23 |
| 100 | 0 | 24.24 | 54.13 | 70.62 | 35.92 | 67.68 | 85.71 | 38.42 | 70.37 | 88.00 |
| 100 | 1 | 31.73 | 77.09 | 97.38 | 33.61 | 84.64 | 113.34 | 34.23 | 85.67 | 113.37 |
| 100 | 8 | 14.02 | 211.14 | 350.51 | 15.03 | 212.44 | 351.79 | 15.66 | 212.47 | 351.79 |

On ext4 with 100 participants and author keys, throughput fell from 200.85 to 151.75 publications/s with eight nodes (−24.45%, `p=0.002`). All-recipient p99 rose from 88.00 to 351.79 ms. A single room key used one node. The 10-client, eight-node, room-key series ranged from 198.6 to 744.1 publications/s across six repetitions. Its median of 305.1 publications/s does not establish a gain over zero nodes (`p=0.589`).

### Broadcast queue

The initial 64-event queue test produced 494, 499, and 499 failed operations out of 500 with zero, one, and eight nodes, respectively. An overflow disconnected the subscriber. This diagnostic run is excluded from throughput comparisons. The tested example raised each subscriber queue to 512 pointers with a shared event for its recipients. Default `rpc.Sessions{}` retains 64 slots. [Initial run](benchmarks-locality/burst-before.txt) · [Example server](https://github.com/v-grabko1999/seagull_example/blob/main/internal/server/server.go)

The microbenchmark allocates one subscriber channel alone, with no session, data, or frames. Eight repetitions ran for 350 ms. [Microbenchmark](../rpc/events_test.go)

| Channel type and slot count | ns/queue | B/queue | Allocations |
| --- | ---: | ---: | ---: |
| Values, 64 | 504.1 | 2,416 | 2 |
| Pointers, 64 | 185.6 | 624 | 2 |
| Pointers, 512 | 892.9 | 4,976 | 2 |

The library queue with 64 pointers takes 624 B, down from 2,416 B. The example uses 512 pointers for 4,976 B per queue, or 2,560 B more than the old implementation. At 500 sessions the difference is 1,280,000 B, about 1.22 MiB. Whole-chat measurements include event and payload allocations.

Overflow or failure to acknowledge an event within four seconds can end the session. Recovery after a disconnect is limited to available history. The burst measures delivery to connected recipients and leaves restart delivery untested.

## Compute and payload size

`BenchmarkWorkload` runs sequential calls without SQLite on a shared budget of eight Go processors. Each configuration ran six times for 800 ms. [Benchmark](../cluster/workload_benchmark_test.go)

| Scenario | Monolith, µs | Without nodes, µs | One node, µs |
| --- | ---: | ---: | ---: |
| Empty RPC | 97.8 | 99.9 | 227.7 |
| Empty DTO | 100.8 | 102.0 | 236.3 |
| 128 B | 104.4 | 105.5 | 245.2 |
| 1 KiB | 168.3 | 168.3 | 364.1 |
| 16 KiB | 248.4 | 249.2 | 503.3 |
| 256 KiB | 1,490.8 | 1,501.8 | 3,201.9 |
| 1 MiB | 5,499.4 | 5,471.8 | 11,566.8 |
| Stream 64 KiB | 399.4 | 406.9 | 2,112.6 |
| 1 000 iterations | 106.9 | 105.8 | 247.7 |
| 100 000 iterations | 237.7 | 237.0 | 373.0 |
| 1 000 000 iterations | 1,401.3 | 1,397.2 | 1,555.6 |

For 128 B, the extra route cost 140.8 µs. Delegating a 64 KiB stream took 2.11 ms versus 0.40 ms locally. Logical RPC hops exclude stream part transfers and response waits.

`BenchmarkNestedCalls` retains the historical dependency selection in the test package. Local execution took 107.0 µs and two hops, and distributed A–B–C took 726.7 µs and 12 hops. The newer generator keeps regular dependencies local. [Historical routing test](../cluster/legacy_route_test.go)

### Shared CPU budget

`BenchmarkWorkloadParallel` sends 128 bytes with `work=0` in one process with `GOMAXPROCS=8`. Columns 0–8 are RPC/s by node count. Seven 2-second repetitions per point produced 175 runs.

| Clients | 0 | 1 | 2 | 4 | 8 | p99 with 0, ms | p99 out of 8, ms |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 9,457 | 4,119 | 4,137 | 4,090 | 4,096 | 0.17 | 0.50 |
| 10 | 70,268 | 27,615 | 29,583 | 30,460 | 31,358 | 0.77 | 1.74 |
| 50 | 76,036 | 34,634 | 35,954 | 35,231 | 35,112 | 2.45 | 4.09 |
| 100 | 78,100 | 35,056 | 36,390 | 36,119 | 35,678 | 4.52 | 7.34 |
| 500 | 71,174 | 30,648 | 32,684 | 32,728 | 32,454 | 20.13 | 36.25 |

With 500 clients, eight nodes on the same CPU budget reduced throughput from 71,174 to 32,454 RPC/s (−54.40%) and increased p99 from 20.13 to 36.25 ms. For this short call with no compute, the extra gateway path slowed all five client counts.

### Separate processes with additional CPU

`BenchmarkComputeProcesses` uses 16 clients, `GOMAXPROCS=2` shared by the server and clients, plus one Go processor per node. `benchCompute` is the iteration count of the synthetic calculation. Seven 1.5-second repetitions per point produced 280 runs. Columns 0–4 are RPC/s. [Benchmark](../cluster/process_benchmark_test.go)

| Iterations | 0 | 1 | 2 | 4 | p99 with 0, ms | p99 with 4, ms |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | 24,140.0 | 14,559.0 | 14,791.0 | 14,435.0 | 1.97 | 2.78 |
| 10,000 | 20,904.0 | 14,334.0 | 14,295.0 | 13,958.0 | 2.15 | 2.82 |
| 25,000 | 17,642.0 | 12,422.0 | 14,394.0 | 14,204.0 | 2.38 | 2.76 |
| 50,000 | 13,686.0 | 9,320.0 | 14,339.0 | 14,062.0 | 2.76 | 2.76 |
| 75,000 | 11,452.0 | 7,215.0 | 13,266.0 | 13,988.0 | 3.17 | 2.76 |
| 100,000 | 9,781.0 | 5,830.0 | 11,226.0 | 14,228.0 | 3.56 | 2.72 |
| 250,000 | 5,178.0 | 2,753.0 | 5,482.0 | 10,484.0 | 6.53 | 3.13 |
| 500,000 | 2,892.0 | 1,401.0 | 2,889.0 | 5,850.0 | 12.01 | 4.14 |
| 1,000,000 | 1,535.0 | 741.9 | 1,490.0 | 3,034.0 | 22.74 | 6.85 |
| 2,000,000 | 794.0 | 392.9 | 760.9 | 1,553.0 | 45.64 | 13.03 |

Without computation, four separate nodes reduced throughput by 40.20% relative to local execution. At 25,000 iterations they were 19.49% slower. At 50,000 their median was 2.75% higher (`p=0.165`), and at 75,000 it was 22.14% higher (`p=0.001`). At 1,000,000 iterations, four nodes yielded **3,034 versus 1,535 RPC/s** (+97.65%, `p=0.001`) and p99 of 6.85 versus 22.74 ms. For this calculation, a single node with one Go processor is slower than a local server sharing two processors with its clients. Crossovers depend on the code, hardware, and available CPU.

Metrics for 1,000,000 iterations. Node process metrics are summed within each repetition. The **Total** column adds the two CPU medians.

| Nodes | Gateway and client CPU, ms/op | Node CPU, ms/op | Total, ms/op | Gateway heap, MiB | Node heap, MiB | Gateway goroutines | Node goroutines |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | 1.30 | 0.00 | 1.30 | 2.80 | 0.00 | 263.0 | 0.0 |
| 1 | 0.36 | 1.34 | 1.70 | 3.44 | 1.74 | 275.0 | 10.0 |
| 2 | 0.28 | 1.33 | 1.61 | 2.82 | 3.88 | 284.0 | 20.0 |
| 4 | 0.23 | 1.31 | 1.54 | 2.21 | 4.88 | 302.0 | 40.0 |

### Worker selection and tracing

`BenchmarkPlacement` measures isolated routing operations, with eight 350 ms repetitions. It excludes the network path to the node. [Benchmark](../cluster/placement_benchmark_test.go)

| Action | ns/op | B/op | Allocations/op |
| --- | ---: | ---: | ---: |
| `no_nodes` | 21.70 | 0 | 0 |
| `origin` | 211.40 | 336 | 2 |
| `marshal128` | 1,575.50 | 1,088 | 18 |
| `least_busy_8` | 267.15 | 0 | 0 |
| `key_8` | 2,476.00 | 0 | 0 |
| `reserve_release_8` | 573.60 | 32 | 1 |

With no nodes, the check took 21.7 ns with zero allocations. Key-based selection among eight nodes took 2.48 µs, and selecting the least-busy node took 267 ns. Full RPC also includes authorization, serialization, and networking.

The trace test compares `noop` with OpenTelemetry span recording using `AlwaysSample`, without an exporter or collector. Each mode ran six times for 950 ms. [Tracing benchmark](https://github.com/v-grabko1999/seagull_example/blob/main/test/integration/distribution_benchmark_test.go)

| Execution | Without recording, µs | With recording, µs | Change in time | B/op without and with recording | Allocations without and with recording |
| --- | ---: | ---: | ---: | ---: | ---: |
| Local Send | 410.3 | 427.5 | +4.21% | 27,806 → 34,579 | 382 → 417 |
| Separate Chat and Video | 584.9 | 612.0 | +4.64% | 43,050 → 52,628 | 515 → 563 |

[Nested call results](benchmarks-locality/raw/core.txt) · [MessagePack, wire, and codec at 4 KiB](benchmarks-locality/raw/stages.txt) · [Previous chat measurements](benchmarks-locality/raw/chat-g2.txt)

## Build, startup, and connection

The runner creates separate monolith and profile build directories with the same prebuilt PWA assets. After a trial launch, it runs seven rounds per mode for 35 results. The Go cache is warm. `go tool seagull build` covers generation and all binaries for the mode. Equal times on multiple profile rows refer to a shared build. `go build` is timed separately for each binary. CLI times exclude the UI build. [Runner](https://github.com/v-grabko1999/seagull_example/blob/main/test/bench-deployment.mjs)

| Program | Bytes | CLI per mode, s | go build, s | Time to readiness, ms | RSS, MiB | DB descriptors |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Server without profiles | 32,988,549 | 2.97 | 1.47 | 25.48 | 19.54 | 1 |
| Server with profiles | 33,145,876 | 6.62 | 1.47 | 25.51 | 20.00 | 1 |
| Chat | 18,722,372 | 6.62 | 1.12 | 15.79 | 14.67 | 1 |
| Video | 20,211,320 | 6.62 | 1.12 | 15.25 | 16.00 | 1 |
| Chat and Video | 20,321,422 | 6.62 | 1.11 | 15.59 | 16.19 | 1 |

Sizes describe binaries in the measurement directories. Within one directory, `go build` and the CLI produced byte-identical files. Other paths and build IDs can change size. `go tool nm` verified that nodes only contained their declared roots and that the monolith had neither the Gateway nor node credential issuer startup.

Profile support added 157,327 bytes to the server binary, about 0.48%. Server readiness used a successful `/identity` response at the time of the benchmark. Node readiness was timed to its post-registration log. Credentials were issued before starting the node timer. RSS and open descriptors for the main DB file came from `/proc` at readiness. WAL and SHM descriptors do not count as separate connections.

### Initialization

`BenchmarkLifecycle` ran six times with eight iterations each. `ServerNew` creates the HTTP handler and a fresh database. `ServerTree` constructs the application and runs migrations. Nodes open a prepared database. `WorkerConnect` measures connection after constructing the tree. Cleanup is outside the timer. These stages overlap, so the timings should not be added. [Lifecycle benchmark](https://github.com/v-grabko1999/seagull_example/blob/main/test/integration/lifecycle_benchmark_test.go)

| Operation | µs/op | B/op | Allocations/op |
| --- | ---: | ---: | ---: |
| `ServerNew` | 4,078.8 | 641,494 | 1,228 |
| `DialAndHandshake` | 1,101.1 | 97,301 | 838 |
| `ServerTree` | 3,386.5 | 584,052 | 633 |
| `Tree-chat` | 366.8 | 6,091 | 118 |
| `Tree-video` | 373.0 | 8,242 | 129 |
| `Tree-chat-video` | 369.2 | 8,307 | 132 |
| `WorkerConnect` | 1,345.4 | 96,630 | 874 |
| `Register` | 63,423.3 | 15,626 | 175 |

## Profiling

The pprof tables list the top 15 entries of CPU, `alloc_space`, mutex, and block profiles from separate instrumented runs. Profiles include startup and shutdown. `flat` is a function's own cost, and `cum` includes its callees. Wait times can overlap across goroutines. [pprof output](benchmarks-locality/profiles.txt)

| Mode | Profiled workload |
| --- | --- |
| `mono` | Local `Chat.Send128`, 5 s |
| `chat` | `Chat.Send128` with one Chat node, 5 s |
| `parallel` | 100 clients, 8 nodes, 128 B payload, no application DB, 6 s |
| `delivery` | 3,000 publications, 100 clients, 8 nodes, author key, every delivery checked |

In `mono`, `chat`, `parallel`, and `delivery`, `Syscall6` accounted for the largest individual CPU share at 17.68%, 14.72%, 22.45%, and 27.23%, respectively. That common syscall entry does not distinguish network and file I/O by itself. In `delivery`, `io.ReadAll` accounted for 11.59% of allocated bytes, GCM buffer creation for 9.26%, and `bytes.growSlice` for 6.66%. These percentages describe cumulative allocations, not peak memory.

In `delivery`, `selectgo` and `chanrecv1` accounted for 55.80% and 44.14% of blocking, respectively, including goroutines waiting for work. The mutex profile recorded 754 ms of cumulative waiting across the run.

In `delivery`, `Endpoint.send` and its callees covered 39.32% of CPU samples. The nested `sessionCodec.WriteMessage` and `Channel.WriteMessage` covered 39.23% and 38.76%. These shares overlap. The `Channel.ReadMessage` path covered 19.04%. Inspect them after a full run with `go tool pprof -top -cum -nodecount=220 "$work/full/profiles/delivery.test" "$work/full/profiles/delivery.cpu"`.

## Practical conclusions

- For a chat with one local shared file and a small sequential workload, start with a monolith. Add profiles in advance if needed. In this series, server readiness barely changed and nodes connected later.
- For lengthy independent computation, test separate processes on a representative CPU budget. Even short calls reveal network and encoding costs.
- Use `rpc.ServerOnly` for components that require one server-side state. Each call across that boundary adds two hops.
- For this example, first measure SQL query cost, wait time for the single writer, and the cost of preparing and sending fan-out events. Prepared statement reuse and ordered batch delivery were candidates left unmeasured in this series.
- The in-flight limit matters for burst latency. Guaranteed delivery after disconnect would require tracking each subscriber's position or another recovery policy. See the existing delivery guarantees. [Data, events, and failures](distribution.md#data-events-and-failures)

## Reproducing the measurements

For the historical scripts, work in the shared parent directory from the archived G3 checkout. This series requires Bash, Go, Node.js 24 with `node:sqlite`, Linux `findmnt` and `lscpu`, access to `/proc`, available loopback, and adequate file descriptors for 500 connections. Use copies of the snapshots in `$HISTORY/g1` and `$HISTORY/g2` with the original directory names and `internal/client/placement_baseline_test.go` as a G1 overlay. In G3 the existing `replace` directives in `go.mod` suffice, and local `go.work` and `go.work.sum` are supported. [Build verification](verification.md)

```sh
set -eu
work=$(mktemp -d)
mkdir "$work/bin"
GOBIN="$work/bin" go install golang.org/x/perf/cmd/benchstat@v0.0.0-20261209194708-331cfee220ce
export BENCHSTAT="$work/bin/benchstat"
(cd seagull_example && make server)
suite=seagull-rpc/docs/benchmarks-locality
SMOKE=1 bash "$suite/measure.sh" "$HISTORY/g1" "$HISTORY/g2" "$work/smoke"
```

The abbreviated run checks that the builds and tests execute. For a full series, use a new results directory and stop competing tests. The script does not change host settings. The original TERRA measurements recorded mining state separately and restored it on shell exit. To reproduce that condition on TERRA with the owner's permission, check `/usr/bin/tera mining` and pause Monero with `/usr/bin/tera mining pause monero` only if active. Restore it with `/usr/bin/tera mining start monero` on success or failure only if it was running before measurement. Leave the other miners alone.

```sh
unset SMOKE
DISK_TMPDIR="$HOME/.cache" bash "$suite/measure.sh" "$HISTORY/g1" "$HISTORY/g2" "$work/full"
node "$suite/summarize.mjs" "$work/full" --check
bash "$suite/profiles.sh" "$work/full/profiles" > "$work/pprof.txt"
node "$suite/paired.mjs" "$work/full" timed
DISK_TMPDIR="$HOME/.cache" bash "$suite/repeat-disk.sh" "$HISTORY/g1" "$HISTORY/g2" "$work/fixed"
```

`DISK_TMPDIR` points to an **existing** directory on another filesystem. Check the exact host with `findmnt -no FSTYPE -T "$HOME/.cache"`. Leaving it unset skips the additional ext4 series. The full run reported here used both filesystems. With a current checkout, the supported transport runner builds a temporary worker and client test program with a matching server identity. The following run measures 500 users and eight workers in all six transport orders.

```sh
(cd seagull_example && GOMAXPROCS=8 bash test/bench-transports.sh "$(mktemp -d)" balanced)
```

See the [current protocol comparison](benchmarks-transports/2026-12-31/modular/README.md) for the latest measurement details. Reanalyzing saved data needs no G1 or G2 source tree. Work from a copy of the results directory because the summary script overwrites derived tables. [Summary script](benchmarks-locality/summarize.mjs)

```sh
cp -R "$suite" "$work/recheck"
(cd "$work/recheck" && sha256sum -c SHA256SUMS)
node "$suite/summarize.mjs" "$work/recheck" --check
node "$suite/paired.mjs" "$work/recheck" timed
node "$suite/summarize.mjs" "$work/recheck/fixed"
node "$suite/paired.mjs" "$work/recheck/fixed" fixed
(cd "$work/recheck" && sha256sum -c SHA256SUMS)
cmp "$suite/medians.csv" "$work/recheck/medians.csv"
cmp "$suite/benchstat.txt" "$work/recheck/benchstat.txt"
```

The runner writes full logs, raw numeric rows, pprof test binaries, and profiles to the output directory. The repository preserves numeric results with Go headers and text reports. Temporary service directories and credentials are excluded. [Measurement runner](benchmarks-locality/measure.sh)
