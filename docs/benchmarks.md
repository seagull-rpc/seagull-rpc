# Cost of distribution in Seagull RPC

> Historical results for the versions and working trees identified below. The reproduction commands target those historical snapshots. Links to relocated tests point to the present source tree. [Current refactoring verification](refactoring.md) · [Paired measurements](benchmarks-architecture/README.md)

[Architecture](architecture.md) · [Distribution configuration](distribution.md) · [CSV medians](benchmarks/medians.csv) · [benchstat comparisons](benchmarks/benchstat.txt)

The monolith was the fastest simple configuration for this chat. `Chat.Send` took 220 µs with local Auth and Chat, and 746 µs with two separate nodes. With no nodes, the route check cost 22 ns and allocated nothing. Distributed computation improved throughput when parallel requests could use additional CPU resources.

## Test conditions

Measurements ran December 28–29, 2026 on Linux Mint 27, kernel `7.3.10-TERRA`, and Go 1.27.5 linux/amd64. The host had two 2.60 GHz Xeon E5-2690 v4 CPUs, 28 physical cores, 56 logical CPUs, two NUMA nodes, and about 62.8 GiB RAM from `/proc/meminfo`. The frequency governor was `performance`, with no manual pinning. Each harness used a separate SQLite file in `t.TempDir()` on tmpfs. The timings exclude physical disk performance.

- RPC benchmarks use real encrypted WebSocket connections on loopback. Connection startup, profile registration, and handshakes are outside the timer. The stream test includes opening the stream, transferring data, and getting the result, including opening the reverse channel to a node.
- Regular series ran sequentially without `-race` or profiling, with `GOMAXPROCS=8`. Clients, server, and nodes share one process unless the result is marked separate-process. In that experiment, clients and server share a process with `GOMAXPROCS=2`, and each worker runs separately with `GOMAXPROCS=1`.
- Each scenario reports medians from six to eight runs. p50, p95, p99, and maximum are calculated per run, then summarized by their medians. Quantiles use nearest rank and at most the first million operations per run. Average and maximum latency include all operations. Under load, `ns/op` means elapsed time per completed operation, while `avg-ns` describes individual client latency.
- `cpu-ns/op` is process user and system CPU time from `getrusage`. `heap-B` and `goroutines` are snapshots taken at the end with connections open. Allocations per operation are reported separately. For separate processes, `worker-*` sums child workers and other resource metrics cover the client/server process.
- `hops/op` counts logical one-way request or response transmissions. Client → server → client is two hops. A remote handler adds two and a callback to its owner adds two more. Data frames, FIN, controls, and background Broadcast do not count. Counts follow call structure and checked counters. In chat, `local/op` and `remote/op` count Auth and Chat, and hop counts include private state calls. An expected guest 401 counts as a successful test result.
- The first pre-change run used an active CPU miner. The baseline was repeated on preserved initial working trees with it paused, and the updated version used the same pause. Outputs retain Go headers and numeric rows and exclude session logs. Compare matching background load conditions. [Initial run](benchmarks/before-initial.txt) · [Baseline control](benchmarks/before.txt) · [Updated version](benchmarks/after.txt)
- The base revisions `6c118842` for `seagull-rpc`, `106e9a2e` for `seagull_example`, and `35d37b0f` for `seagull-rpc-ts` already had local changes. The benchmarks used those working trees including uncommitted files. The initial example received the same test through `go test -overlay`, and the test forces WS to avoid mixing it with WebRTC. [Baseline test](https://github.com/v-grabko1999/seagull_example/blob/main/test/integration/placement_baseline_test.go)

The updated version has 1,107 saved results across 168 scenarios. The 917 runs in 142 scenarios that report `errors` all report zero. The initial and control series each contain 78 results for the same 11 scenarios. A separate eight-run diagnostic series that replaced the profile check is excluded from the updated totals.

## Before-and-after control

One client reads empty history or sends 128 bytes with a new `OperationID`. Times are in µs per call. Percentages and p-values compare runs with idle CPU, using a 0.05 significance threshold. The initial measurement with active background load is retained for audit.

| Placement | Method | Initial measurement | Before, mining paused | After, mining paused | Change in time | Allocations before → after |
|---|---|---:|---:|---:|---:|---:|
| Monolith | History | 177.3 | 106.7 | 109.4 | +2.52% | 114 → 106 |
| Monolith | Send | 250.5 | 131.7 | 222.1 | +68.69% | 249 → 263 |
| Gateway, 0 nodes | History | 181.3 | 108.2 | 108.3 | p=0,798 | 116 → 106 |
| Gateway, 0 nodes | Send | 285.2 | 132.1 | 221.2 | +67.43% | 251 → 264 |
| Chat on a node | History | 821.7 | 469.9 | 373.0 | −20.62% | 463 → 337 |
| Chat on a node | Send | 1093.5 | 529.4 | 506.2 | −4.40% | 630 → 525 |

**The local Send regression was measurable.** Before the change, Send checked sign-in alone. In the updated version tested here, `Auth.Check` reads the current profile from SQLite. An isolated `PostingAllowed` costs 37.69 µs. A separate diagnostic overlay temporarily replaced the read in `identity.CanPost` with a nonempty-name check for the confirmed sign-in. Send then took 134.5 µs, compared with 222.1 µs with the read (−39.46%, `p<0.001`). The 87.6 µs difference also includes scheduling and other work in the process. The normal build reads the profile and returns storage errors to its caller. [Diagnostic results](benchmarks/controls.txt)

The existing `ClientStages/records/4KiB` microbenchmark took 59.59 → 59.66 µs for the complete codec path (`p=1.000`). No significant change was detected in any of the five stages. `4KiB` is a fixture name, and actual `work-B` was 2612.

## Microbenchmarks

| Operation | ns/call | B/op | allocs/op |
|---|---:|---:|---:|
| Direct Go call, without inlining | 5.62 | 0 | 0 |
| Through a Go interface | 12.51 | 0 | 0 |
| Generated RouteAuth, no nodes | 129.75 | 48 | 1 |
| Local session validity check | 125.55 | 0 | 0 |
| Gateway fast path with no nodes | 21.96 | 0 | 0 |
| Least busy among 8 nodes | 255.7 | 0 | 0 |
| Short-key selection among 8 nodes | 2463.5 | 0 | 0 |
| Reserve, token, pending, and release among 8 nodes | 569.4 | 32 | 1 |
| Origin with one session key | 208.4 | 336 | 2 |
| MessagePack encoding for a 128-byte call | 1643.5 | 1088 | 18 |
| SQLite user profile check | 37693.5 | 901 | 25 |

For the interface and adapter comparison, `Check` makes a cheap context check. The adapter keeps the path for cycle protection. Without nodes, `Gateway` skips the global lock, key calculation, token, and serialization. Short keys use a stack buffer with the same hash input order. Long keys may allocate.

## Basic RPC and message size

One client makes one request at a time. `Empty` sends empty structures. `DTO` returns a same-size byte array filled with a reproducible pattern. Sizes are for one direction before encoding. The last row streams 64 KiB and verifies the byte count in the response.

| Scenario | Monolith, µs | Gateway without nodes, µs | 1 node, µs | Node p99, µs | B/op monolith → node |
|---|---:|---:|---:|---:|---:|
| Empty | 97.7 | 99.6 | 225.9 | 351.4 | 6278 → 15446 |
| DTO 0 B | 102.1 | 103.3 | 235.5 | 357.6 | 7081 → 16848 |
| DTO 128 B | 105.7 | 107.9 | 242.5 | 472.6 | 10852 → 24716 |
| DTO 1 KiB | 168.9 | 172.0 | 360.9 | 613.0 | 23100 → 49742 |
| DTO 16 KiB | 247.7 | 251.2 | 503.6 | 909.9 | 231531 → 463392 |
| DTO 256 KiB | 1493.6 | 1495.1 | 3207.0 | 3916.5 | 3300038 → 6563081 |
| DTO 1 MiB | 5372.5 | 5427.1 | 11471.1 | 17085.6 | 10770854 → 21465321 |
| Stream 64 KiB | 400.8 | 389.9 | 2445.8 | 3519.6 | 619174 → 3128271 |

Cluster support with no nodes added 1.88 µs to empty RPC (+1.92%, `p=0.002`) and 2.17 µs to the 128 B DTO (+2.05%, `p=0.002`). Allocations stayed equal within each pair. The difference covers the full test path. Selecting the local route alone takes about 22 ns. Chat's `History16` and `Send128` showed inconclusive differences between monolith and empty Gateway (`p=0.937` and `p=0.394`). `RouteAuth` adds one allocation to Send when enabled.

One node adds 126.3 µs and two transmissions to empty RPC compared with an empty Gateway, or 134.7 µs for the 128 B DTO. This estimates **63–67 µs per logical direction** for light calls in this harness. It includes encoding, scheduling, waiting, and parsing. Larger payloads, streams, queues, and different networks can produce different costs.

## Chat, application authorization, and streams

One registered client and one guest connect. There are 16 messages of 128 B each before history or export. `History16` returns all 16. `Guest` calls `Chat.History` without an active sign-in. `Export16` reads `VirtualChat.Export` through its terminal result and checks the count. `Send128` includes a new operation, an SQLite profile check, and queuing the Broadcast event. The Send response can precede delivery to subscribers.

| Topology | Send, µs | RPC/s | p99 Send, µs | History16, µs | Guest, µs | Export16, µs | Send hops |
|---|---:|---:|---:|---:|---:|---:|---:|
| Monolith | 219.9 | 4547 | 388.0 | 208.2 | 102.6 | 515.3 | 2 |
| Gateway without nodes | 217.6 | 4596 | 378.8 | 208.1 | 104.1 | 521.7 | 2 |
| Auth node | 475.8 | 2102 | 776.3 | 208.9 | 104.5 | 520.8 | 6 |
| Chat node | 491.5 | 2034 | 763.7 | 631.6 | 102.3 | 2060.5 | 6 |
| Separate Auth and Chat | 745.8 | 1341 | 1107.5 | 635.0 | 102.5 | 2056.5 | 10 |
| Combined node | 735.9 | 1359 | 1105.6 | 631.8 | 102.8 | 2077.2 | 10 |
| 2 replicas of each | 744.4 | 1343 | 1080.6 | 632.0 | 102.8 | 2071.5 | 10 |
| All slots occupied | 216.9 | 4610 | 383.1 | 206.7 | 102.5 | 517.5 | 2 |

The replica test runs two Auth and two Chat instances. Every message in the one room uses `public-room`. This sequential scenario measures replica selection. In saturation, an open stream holds the only slot on the combined node and Auth and Chat execute locally. The test checks per-service reservations for every call. Guest denials produced zero Auth or Chat reservations.

| Send | Mean, µs | p50 | p95 | p99 | Maximum | CPU, µs/op. | B/op | allocs/op | Heap, MiB | Goroutines |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Monolith | 219.8 | 212.0 | 255.5 | 388.0 | 776.9 | 448.1 | 23572 | 264 | 8.2 | 52 |
| Gateway without nodes | 217.5 | 210.3 | 252.6 | 378.8 | 721.6 | 445.0 | 23602 | 265 | 7.3 | 54 |
| Auth node | 475.6 | 459.3 | 550.8 | 776.3 | 1139.6 | 776.8 | 40618 | 488 | 5.6 | 70 |
| Chat node | 491.4 | 481.1 | 546.0 | 763.7 | 1084.8 | 755.9 | 51256 | 525 | 10.9 | 70 |
| Separate Auth and Chat | 745.6 | 728.7 | 838.8 | 1107.5 | 1486.8 | 1088.9 | 68236 | 748 | 10.2 | 86 |
| Combined node | 735.7 | 720.0 | 814.5 | 1105.6 | 1432.0 | 1071.5 | 68222 | 748 | 9.4 | 70 |
| 2 replicas of each | 744.3 | 727.5 | 818.1 | 1080.6 | 1545.2 | 1091.8 | 68246 | 748 | 9.2 | 118 |
| All slots occupied | 216.8 | 210.2 | 248.7 | 383.1 | 625.3 | 441.1 | 23604 | 265 | 7.8 | 80 |

The private `Auth.Check` was measured through the test entry point `Bench.Check` and an in-memory check. It took 98.3 µs locally, 103.6 µs with an empty Gateway, and 348.8 µs on an Auth node with a callback to the owner. **One remote dependency adds 245.2 µs** for four logical transmissions. For full Send, adding an Auth node to an empty Gateway costs 258.2 µs. With a Chat node already present, adding separate Auth costs 254.3 µs.

Two separate nodes and one combined node took 745.8 and 735.9 µs, respectively (`p=0.093`). The hop count stays the same because the server owns both the session and room, and admission completes before Chat selection. The measured benefit of combining nodes was inconclusive. Direct calls between colocated dependencies are candidates only when the chain can run independently of shared state and preserve authorization checks.

## Nested calls

Each scenario runs A → B → C and validates the chain's result. A remote worker requests a dependency through its owner, which can execute it locally or delegate it to another node.

| Remote services | Time, µs | p99, µs | Local | On nodes | Hops |
|---|---:|---:|---:|---:|---:|
| None | 107.3 | 152.6 | 3 | 0 | 2 |
| B | 352.9 | 592.7 | 2 | 1 | 6 |
| A and C | 474.9 | 810.9 | 1 | 2 | 8 |
| Separate A, B, and C | 716.7 | 1177.3 | 0 | 3 | 12 |
| A on a combined node with 1 slot | 350.1 | 589.2 | 2 | 1 | 6 |

A occupies the only shared slot, so B and C run locally without waiting for it. The three-node chain adds 609.3 µs and ten transmissions relative to the local chain.

## Increasing clients and nodes

Each client opens one WS session and starts the next call immediately after the response. The DTO uses 128 B, each node has capacity 1024, and the series increases the client count. All processes run on one host. The table gives RPC/s.

| Nodes | 1 client | 10 | 50 | 100 | 500 |
|---:|---:|---:|---:|---:|---:|
| 0 | 9629 | 70431 | 76383 | 77860 | 71773 |
| 1 | 4152 | 27270 | 34741 | 35011 | 30582 |
| 2 | 4126 | 29723 | 36180 | 36557 | 33062 |
| 4 | 4131 | 30485 | 35523 | 36438 | 32886 |
| 8 | 4088 | 31412 | 35482 | 35851 | 32692 |

The 500-client latencies are in milliseconds. Heap and goroutines include both ends of open connections.

| Nodes | Mean | p50 | p95 | p99 | Maximum | CPU, µs/op. | Heap, MiB | Goroutines |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 0 | 6.96 | 5.98 | 15.78 | 19.70 | 30.25 | 110.8 | 49.1 | 8007 |
| 1 | 16.31 | 13.60 | 21.55 | 22.51 | 26.84 | 252.4 | 43.8 | 8026 |
| 2 | 15.10 | 13.89 | 24.43 | 27.85 | 41.74 | 238.7 | 42.4 | 8042 |
| 4 | 15.18 | 14.13 | 28.05 | 32.93 | 56.55 | 240.8 | 38.3 | 8074 |
| 8 | 15.27 | 14.04 | 30.00 | 36.49 | 64.36 | 242.7 | 39.9 | 8138 |

Local throughput peaked at 77,860 RPC/s with 100 clients. At 500 clients, increasing nodes from one to eight raised throughput from 30,582 to 32,692 RPC/s and p99 from 22.51 to 36.49 ms. Two nodes gave the highest remote median at 33,062 RPC/s. The 175 runs checked 13,974,596 replies with zero errors. Nodes share the same CPU budget, and delegation adds another pair of handlers and encodings to each light call. Open sessions explain much of the goroutine count. `TestClusterCleanup` checks that they close.

## When additional CPUs help

Separate child processes connect to Gateway like ordinary nodes. Sixteen concurrent clients share a parent process with `GOMAXPROCS=2`. Each node adds one Go execution slot. Each operation runs `x = x*1664525 + 1013904223` on `uint64` for the configured number of iterations, and the client verifies the result. The table reports RPC/s.

| Iterations | Local | 1 process | 2 processes | 4 processes | 4 / local |
|---:|---:|---:|---:|---:|---:|
| 0 | 23515 | 14949 | 14672 | 14182 | 0,60× |
| 10000 | 20553 | 14490 | 14796 | 13989 | 0,68× |
| 25000 | 16729 | 12264 | 14568 | 13923 | 0,83× |
| 50000 | 13211 | 9247 | 14426 | 13971 | 1,06× |
| 75000 | 10919 | 7136 | 13102 | 13914 | 1,27× |
| 100000 | 9838 | 5784 | 11192 | 13941 | 1,42× |
| 250000 | 5216 | 2743 | 5493 | 10494 | 2,01× |
| 500000 | 2916 | 1397 | 2917 | 5852 | 2,01× |
| 1000000 | 1555 | 742 | 1507 | 3038 | 1,95× |
| 2000000 | 810 | 392 | 762 | 1551 | 1,91× |

Two and four child processes first outperformed local execution between 25,000 and 50,000 iterations. At 50,000 they gained 9.20% and 5.75%, respectively (both `p=0.001`). At one million iterations, four processes gave 3,038 versus 1,555 RPC/s (+95.37%). The two-process result at one million was inconclusive (`p=0.197`). One single-slot node was slower than the two local slots throughout. At one million iterations, the local client/server process used a median 1,287 µs of CPU per operation. With four nodes, the parent used 228 µs/op and the children added 1,312 µs/op. p99 fell from 22.91 to 6.94 ms.

This experiment adds compute capacity. With a single sequential client, one million iterations took 1,391 µs locally and 1,545 µs on one node. An individual call runs on one worker. The test leaves separate hosts, WAN, network capacity, and packet loss unmeasured. Use representative payloads, RTT, and concurrency for a different machine or business operation.

## Initialization, connection, and tracing

The lifecycle benchmark runs eight iterations per repetition and excludes cleanup. Server creation includes a new database and migrations. Dial includes retrieving the server identity and completing the handshake. Connecting a node includes declaring Auth and Chat. Profile registration includes bcrypt and an SQLite write.

| Operation | ms | B/op | allocs/op |
|---|---:|---:|---:|
| Server creation | 3.471 | 377031 | 552.5 |
| Client connection | 1.163 | 94156 | 833 |
| Node connection | 1.250 | 93232 | 849 |
| Profile registration | 62.242 | 14977 | 161 |

The trace test compares `Chat.Send` using `noop.TracerProvider` with an SDK and `AlwaysSample`. It excludes exporters, network transmission of traces, and storage of finished spans.

| Topology | Disabled, µs | Recording, µs | Change in time | B/op before → after | allocs/op before → after |
|---|---:|---:|---:|---:|---:|
| Monolith | 218.8 | 229.6 | +4.96% | 22825 → 29240 | 256 → 291 |
| Separate Auth and Chat | 749.5 | 769.7 | +2.69% | 66105 → 83254 | 724 → 811.5 |

Time increased in both configurations (`p=0.009` in each), and allocated bytes grew by 28.1% and 25.9%, respectively. Production sampling and export need their own measurements.

## Profiles and findings

For profiled `Send128` with separate Auth and Chat, `Syscall6` accounted for 24.23% of flat CPU samples and `runtime.futex` for 6.48%. In the monolith the shares were 26.52% and 5.27%. The largest sources of allocated bytes in the split configuration were `bytes.growSlice` (14.09%), `io.ReadAll` (10.31%), `gcm.sliceForAppend` (8.62%), and `msgpack.Decoder.readN` (6.20%). `cluster.invocationOrigin` accounted for 0.74%. Profiles include the entire test process and setup. Percentages describe samples across the run.

Sequential Send had about 29 ms of cumulative mutex delay, 97% attributed to `runtime.unlock`. `chanrecv1` and `selectgo` dominated the block profile. Wait times add across goroutines and can exceed elapsed run time.

**Gateway contention.** With eight nodes and 100 concurrent clients, the mutex profile recorded 7.82 s of cumulative wait. `Gateway.reserve` stacks accounted for 2.96 s (37.83%), `Gateway.release` for 1.38 s (17.66%), and `otel.Tracer` for 2.72 s (34.81%). These overlap the parent `dispatch` stack. The CPU profile gave 5.82% to `Gateway.dispatch` and its callees, and 22.91% flat to `Syscall6`. Shared node accounting caused contention. Even with a faster mutex path, delegation would still require a second WS exchange.

1. Keep lightweight chat operations local, especially with one room owner. The bottlenecks here are one SQLite writer, current profile reads, ordered publication, and calls back to the owner. Any permission cache needs reliable revocation.
2. Test expensive computation with additional cores and realistic concurrency. Prefer moving work with small DTOs and few callbacks to nodes.
3. The proposed follow-up was to measure shorter reservation critical sections, tracer reuse with correct provider replacement, frame buffer reuse, and reverse-stream reuse. Check p99, cancellation, and session isolation after each change.

## Reproducing the historical measurements

Use the historical snapshots listed above. Build the TypeScript driver and generate the example first. Run the series sequentially with matching background load. For 500 sessions, check the open-file limit, which was 524288 on this host. On a smaller host, start with ten clients and one node.

```sh
# From the seagull-rpc root
(cd ../seagull-rpc-ts && npm run build)
(cd ../seagull_example && go tool seagull generate)

GOMAXPROCS=8 SEAGULL_BENCH_SIZES=4096 SEAGULL_BENCH_WARM_MS=10 go test -run '^$' -bench '^BenchmarkClientStages$/^records$/4KiB/^(MessagePackEncode|MessagePackDecode|WireEncode|WireDecode|CodecRoundtrip)$' -benchmem -benchtime=300ms -count=6 ./internal/diagnostics

GOMAXPROCS=8 go test -benchmem -count=8 -benchtime=350ms -run '^$' -bench '^BenchmarkPlacement$' ./cluster

GOMAXPROCS=8 go test -run '^$' -bench '^Benchmark(NestedCalls|Workload)$' -benchtime=800ms -count=6 -benchmem -timeout=20m ./cluster

GOMAXPROCS=8 SEAGULL_BENCH_MAX_CLIENTS=500 SEAGULL_BENCH_MAX_NODES=8 go test -run '^$' -bench '^BenchmarkWorkloadParallel$' -benchtime=2s -count=7 -benchmem -timeout=35m ./cluster

GOMAXPROCS=2 SEAGULL_BENCH_PROCESSES=1 go test -run '^$' -bench '^BenchmarkComputeProcesses$' -benchtime=1500ms -count=7 -benchmem -timeout=20m ./cluster

cd ../seagull_example
GOMAXPROCS=8 go test -run '^$' -bench '^BenchmarkPlacementBaseline$' -count=8 -benchtime=700ms -benchmem ./test/integration

GOMAXPROCS=8 go test -p=1 -benchmem -count=8 -benchtime=350ms -run '^$' -bench '^Benchmark(PolicyCall|LocalAuthorization)$' ./test/integration ./internal/service

GOMAXPROCS=8 go test -run '^$' -bench '^BenchmarkPostingAllowed$' -benchmem -count=8 -benchtime=350ms ./internal/modules/users

GOMAXPROCS=8 go test -benchmem -benchtime=8x -count=6 -run '^$' -bench '^BenchmarkLifecycle$' -timeout=4m ./test/integration

GOMAXPROCS=8 go test -run '^$' -bench '^Benchmark(ChatPlacement|Tracing|AuthCheck)$' -benchtime=950ms -count=6 -benchmem -timeout=20m ./test/integration
```

Both parallel series combine five repetitions with two additional runs. We measured the 25,000, 50,000, and 75,000 iteration groups separately in the first series to locate the crossover. Six remote `stream=65536` repetitions disabled reverse-channel logging so connection logs were outside the measurement. The commands above reproduce the full matrix with one invocation per group.

```sh
# From the seagull-rpc root
go install golang.org/x/perf/cmd/benchstat@v0.0.0-20261209194708-331cfee220ce
benchstat docs/benchmarks/before.txt docs/benchmarks/after.txt
(
  cd ../seagull_example
  GOMAXPROCS=8 go test -run '^$' -bench '^BenchmarkChatPlacement$/^separate$/^Send128$' \
    -benchtime=5s -o /tmp/seagull-send.test -cpuprofile=/tmp/send.cpu -memprofile=/tmp/send.mem \
    -mutexprofile=/tmp/send.mutex -blockprofile=/tmp/send.block ./test/integration
)
go tool pprof -top /tmp/seagull-send.test /tmp/send.cpu
go tool pprof -top -alloc_space /tmp/seagull-send.test /tmp/send.mem
go tool pprof -top /tmp/seagull-send.test /tmp/send.mutex
go tool pprof -top /tmp/seagull-send.test /tmp/send.block
GOMAXPROCS=8 SEAGULL_BENCH_MAX_CLIENTS=100 SEAGULL_BENCH_MAX_NODES=8 \
  go test -run '^$' -bench '^BenchmarkWorkloadParallel$/^nodes=8$/^clients=100$' \
  -benchtime=6s -o /tmp/seagull-load.test -cpuprofile=/tmp/load.cpu -memprofile=/tmp/load.mem \
  -mutexprofile=/tmp/load.mutex -blockprofile=/tmp/load.block ./cluster
```

For the monolith profile, use `^mono$` instead of `^separate$`. The pprof summary lists the leading rows for each profile. The benchstat comparisons align matching tests, move placement labels from benchmark names into column names, and retain comparable metrics. CSV includes absolute values, resource usage, and tail latencies. Empty cells represent unavailable metrics. An even number of repetitions can yield fractional median byte or allocation counts. [pprof](benchmarks/profiles.txt) · [benchstat](benchmarks/benchstat.txt) · [CSV](benchmarks/medians.csv)
