# Full application, placement, and load after the architecture refactor

**472 groups, 2 991 measurements.** The tables summarize the main results from the archived benchmark runs. See the [full medians](final/full/medians.csv), [benchstat comparisons](final/full/benchstat.txt), and [profiles](final/full/profiles.txt) for details. Four chat delivery matrices verified 486 000 posts and 61 470 000 deliveries without errors. The totals exclude profiling runs and separate validation series.

This report complements the [two-build comparison](README.md). It compares three generations of RPC and several application deployments. The [first local-dependency series](../benchmarks-locality.md) is recorded separately.

## Separating RPC overhead from the storage change

The original G1 used a monolith and a separate example of manual delegation. In G2, a service running on a node could call back to the server over RPC to access state. In G3, the node constructs Chat and its dependencies through its own factory. Chat accesses storage locally.

The [full application test](https://github.com/v-grabko1999/seagull_example/blob/main/test/integration/placement_baseline_test.go) sends a 128-byte message with a fresh operation ID or reads an empty history over WebSocket. Each combination runs eight times for 700 ms. The table reports median time per operation in microseconds.

| Mode | Operation | G1 | G2 | G3 | G3 time relative to G2 |
| --- | --- | ---: | ---: | ---: | ---: |
| Local execution | `HistoryEmpty` | 102.13 | 101.87 | 315.01 | +209.24% |
| Local execution | `Send128` | 123.29 | 215.83 | 404.34 | +87.34% |
| Gateway without nodes | `HistoryEmpty` | 103.42 | 102.54 | 313.97 | +206.18% |
| Gateway without nodes | `Send128` | 126.34 | 211.04 | 400.65 | +89.85% |
| Delegated Chat | `HistoryEmpty` | 440.43 | 351.41 | 466.43 | +32.73% |
| Delegated Chat | `Send128` | 505.89 | 488.38 | 551.40 | +12.90% |

**All six full-chat operations took longer in G3 than in G2.** In G1 and G2, Room used server memory. G3 uses SQLite for the log and receipts. Authorization and message delivery also changed, so these results include all differences between the revisions.

The [matched workload](https://github.com/v-grabko1999/seagull_example/blob/main/test/benchmarks/placement_test.go) runs the same write without broadcasting in all generations, alternating run order over eight rounds of 950 ms. Its first series is in the [main report](README.md#delegation-cost-with-matched-storage-across-three-generations). The table shows an independent rerun from the full matrix. Tera reported no mains power during the first series. The rerun took place after power returned. Monero was paused during both. Compare revisions within a series.


| Placement | Crossings | RAM, µs | SQLite on tmpfs, µs | SQLite allocations |
| --- | ---: | ---: | ---: | ---: |
| G1, monolith | 2 | 99.40 | 411.26 | 234 |
| G2, monolith | 2 | 101.53 | 410.89 | 229 |
| G2, Chat node | 6 | 355.44 | 712.30 | 486 |
| G2, separate Auth and Chat nodes | 10 | 585.42 | 954.34 | 708 |
| G3, monolith | 2 | 101.09 | 410.83 | 229 |
| G3, Chat node | 4 | 234.57 | 554.10 | 360 |

With the same SQLite write, one G3 Chat node took 22.21% less time than one G2 Chat node. Compared with the G3 monolith, it added 143.27 µs and 131 allocations. These figures describe sequential requests. Gains from concurrent execution across several workers depend on the workload and shared resources.

## Build, binary size, and readiness

The [deployment harness](https://github.com/v-grabko1999/seagull_example/blob/main/test/bench-deployment.mjs) runs a warm-up and seven repetitions in each of two working copies. The earlier revision follows transport optimization. The final revision contains the application factory. Both copies had a byte-identical `clients/apps/pwa/embedded` directory. The Go cache was populated. The earlier CLI needed module metadata for sqlc. Both used `GOPROXY=file://$(go env GOMODCACHE)/cache/download`. In the later measured revision, `go tool seagull build` no longer included SQL generation.

| Binary | Bytes before → after | Change | `go build` after, s | Readiness before → after, ms | RSS after, KiB |
| --- | ---: | ---: | ---: | ---: | ---: |
| Server without profiles | 34 979 415 → 35 142 774 | +0.47% | 1.59 | 28.05 → 30.96 | 21 128 |
| Server with profiles | 35 141 494 → 35 298 197 | +0.45% | 1.57 | 31.34 → 29.22 | 21 452 |
| Chat node | 26 624 723 → 26 949 897 | +1.22% | 1.52 | 19.72 → 18.60 | 19 616 |
| Video node | 28 124 198 → 28 465 643 | +1.21% | 1.55 | 16.67 → 20.80 | 21 188 |
| Combined Chat and Video node | 28 230 421 → 28 555 759 | +1.15% | 1.53 | 18.04 → 19.03 | 21 024 |

Node support added **155 423 bytes** to the final server relative to the final monolith (+0.44%). Median time for the full CLI command was 2.50 → 2.13 s for the monolith and 7.81 → 7.21 s for the server with three profiles. Direct Go builds and CLI builds were byte-identical within a working directory. Paths and metadata can affect binary sizes in other working directories. Each of the five processes held one SQLite file descriptor at startup. Server readiness was measured by a successful HTTP request to `/identity`, and node readiness by its log entry.

Median Video startup rose by 4.13 ms. Individual runs overlapped, spanning 11.07–25.52 ms in the earlier revision and 16.25–22.10 ms in the final revision. The order of monolith and profile builds alternated in each round. The two revisions ran in separate series. Compare the spread in the [before data](final/full/deployment-before.csv), [after data](final/full/deployment.csv), and [medians](final/full/deployment-summary.csv).

### Cost of creating components

The [lifecycle test](https://github.com/v-grabko1999/seagull_example/blob/main/test/integration/lifecycle_benchmark_test.go) ran six times with eight iterations each. Server creation took 4.24 ms. A separate test of constructing server services took 3.62 ms. The Chat, Video, and combined profile dependency trees took 377.66, 382.61, and 377.67 µs respectively. The initial connection including key exchange took 1.13 ms. Connecting a worker took 1.27 ms. User registration including password processing took 67.05 ms. These timings measure separate operations, so do not add their medians.

## Registration, delegation, and local fallback

The [placement test](https://github.com/v-grabko1999/seagull_example/blob/main/test/integration/distribution_benchmark_test.go) exercises `Send128`, including a server built without node declarations. Each number is the median of six 950 ms runs. In the local-registration row, node profiles are present in the build and the test explicitly selects local registration.

| Mode | µs/operation | p95, µs | Bytes/operation | Allocations | Crossings |
| --- | ---: | ---: | ---: | ---: | ---: |
| Built without profiles | 400.84 | 477.70 | 28 582 | 390 | 2 |
| Local registration | 399.58 | 476.27 | 28 574.5 | 390 | 2 |
| Gateway without nodes | 395.34 | 466.39 | 28 569 | 390 | 2 |
| Video-only node | 399.23 | 476.12 | 28 565 | 390 | 2 |
| Only Chat slot occupied | 393.92 | 468.15 | 28 566.5 | 390 | 2 |
| One Chat node | 542.53 | 629.31 | 44 104.5 | 525.5 | 4 |
| Chat and Video on one node | 541.57 | 628.87 | 44 125.5 | 526 | 4 |
| Chat and Video on separate nodes | 544.93 | 634.23 | 44 123 | 526 | 4 |
| Chat replicas | 544.98 | 631.31 | 44 109 | 526 | 4 |

A gateway without connected nodes uses the same number of crossings and allocations as the monolith. The `Send128` time comparison for those modes gave p=0.132. Remote execution adds two crossings and roughly 136 allocations. Replicas offer no throughput advantage in this sequential test. The gateway detects a busy only slot before sending and runs the service locally. If a reply is lost after a node starts the request, the outcome is unknown. A client can retry the publication with the same `OperationID`.

With Chat connected, denying a guest takes 93.97 µs, two crossings, and 96 allocations. The guest request reserves no node. A 16-message history read takes 492.08 µs without nodes and 744.18 µs with a Chat node. Export of the same 16 rows takes 680.91 and 2 009.74 µs, respectively. The stream crossing count covers opening and routing. Later chunks travel in separate frames.

## Local calls and the `ServerOnly` boundary

[BenchmarkLocalTree](../../cluster/local_tree_test.go) executes a chain of ordinary Go calls with zero, one, or two private calls to the server-side owner. It covers six depths, three placements, and three private call counts. Each of the 54 combinations ran six times for 350 ms. Timings are in microseconds.

| Depth | Monolith | No nodes | Node | Node and one reverse RPC | Node and two reverse RPCs |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 91.87 | 92.99 | 216.90 | 334.62 | 444.43 |
| 2 | 93.54 | 94.11 | 216.85 | 330.22 | 439.15 |
| 5 | 92.63 | 93.97 | 217.97 | 333.62 | 446.42 |
| 10 | 97.88 | 98.69 | 214.10 | 328.53 | 445.63 |
| 20 | 98.95 | 98.88 | 216.72 | 340.98 | 457.58 |
| 50 | 105.12 | 105.67 | 225.19 | 353.60 | 463.37 |
| Crossings | 2 | 2 | 4 | 6 | 8 |

Each private RPC to the server adds two crossings. On a node with local dependencies, the counter is four for both one step and fifty steps. Each local call still incurs work. In this synthetic test each step also increments a visit counter. Private operations stay in the server process for the monolith and for a server without nodes.

## One room with different process counts

The [parallel post scenarios](https://github.com/v-grabko1999/seagull_example/blob/main/test/integration/chat_parallel_benchmark_test.go) use WebSocket on both legs. Each combination sends 500 posts six times. Every participant, including the sender, must receive each message. The window supports up to eight posts, except in the separate simultaneous-burst test. Each next send waits for the reply and all deliveries. Request crossing counts exclude broadcasts.

A room key routes all posts to one worker. An author key can use different replicas for users in the same room. With 500 clients, each posts once per run. The test checks the author, text, operation ID and message ID, delivery uniqueness, row count, selected worker, and SQLite integrity. Throughput tables report posts/s. Zero nodes means local execution with the gateway enabled. The harness sets 1 024 concurrent reservations per node so capacity does not limit the burst. The ordinary binary defaults to `-capacity 8`. This setting limits reservations independently of physical connections.

### One process for test clients, server, and nodes

All participants share `GOMAXPROCS=8`. Columns 0 through 8 denote the node count. The last three columns apply to the eight-node configuration and report median nodes used, p95 of an individual delivery to another participant, and p95 time to the final recipient.

| Sessions | Key | 0 | 1 | 2 | 4 | 8 | Used out of 8 | Other recipient p95, ms | All recipients p95, ms |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | Room | 1 679.00 | 1 321.50 | 1 346.50 | 1 296.50 | 1 311.00 | 1 | — | 0.86 |
| 1 | Author | 1 706.00 | 1 337.00 | 1 323.50 | 1 301.00 | 1 308.50 | 1 | — | 0.86 |
| 10 | Room | 2 670.50 | 2 782.00 | 2 826.50 | 2 827.50 | 2 836.50 | 1 | 5.23 | 5.27 |
| 10 | Author | 2 692.00 | 2 812.00 | 2 169.00 | 1 982.00 | 1 949.00 | 5 | 13.76 | 13.76 |
| 50 | Room | 1 955.50 | 2 152.00 | 2 136.00 | 2 235.00 | 2 157.50 | 1 | 5.14 | 6.20 |
| 50 | Author | 1 914.00 | 2 189.50 | 1 965.00 | 1 643.00 | 1 355.00 | 8 | 17.59 | 17.78 |
| 100 | Room | 1 337.00 | 1 425.00 | 1 404.00 | 1 390.00 | 1 408.50 | 1 | 6.27 | 9.60 |
| 100 | Author | 1 374.00 | 1 441.50 | 1 310.50 | 1 251.00 | 1 021.00 | 8 | 14.48 | 18.19 |
| 500 | Room | 324.55 | 331.25 | 327.95 | 323.20 | 329.15 | 1 | 27.23 | 40.15 |
| 500 | Author | 327.90 | 322.30 | 309.65 | 294.45 | 273.70 | 8 | 35.50 | 48.53 |

With 500 users and the author key, all eight replicas handled requests. They processed 273.70 posts/s, compared with 322.30 for one node and 327.90 on the local server. With the room key, one of eight available nodes handled the workload and achieved 329.15 posts/s.

### Separate node binaries

The clients and server share a process with `GOMAXPROCS=8`. Each node has its own process with `GOMAXPROCS=1`, its own identity, and its own connection pool to the same SQLite file. Go CPU and memory figures cover the parent process.

| Sessions | Key | 0 | 1 | 2 | 4 | 8 | Used out of 8 | Other recipient p95, ms | All recipients p95, ms |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | Room | 1 700.50 | 1 254.50 | 1 242.00 | 1 241.00 | 1 238.50 | 1 | — | 0.88 |
| 1 | Author | 1 711.00 | 1 242.00 | 1 247.50 | 1 243.50 | 1 232.00 | 1 | — | 0.90 |
| 10 | Room | 2 633.00 | 3 189.50 | 3 078.50 | 2 992.00 | 3 135.00 | 1 | 3.47 | 3.66 |
| 10 | Author | 2 658.00 | 3 160.50 | 2 346.00 | 1 893.00 | 1 787.00 | 5 | 14.73 | 14.76 |
| 50 | Room | 2 023.00 | 2 266.00 | 2 271.00 | 2 166.50 | 2 223.50 | 1 | 4.68 | 5.99 |
| 50 | Author | 1 945.50 | 2 400.50 | 1 866.00 | 1 569.50 | 1 442.00 | 8 | 19.82 | 20.37 |
| 100 | Room | 1 355.50 | 1 446.00 | 1 470.00 | 1 462.50 | 1 465.00 | 1 | 6.14 | 9.28 |
| 100 | Author | 1 403.50 | 1 485.50 | 1 341.00 | 1 140.50 | 1 042.15 | 8 | 19.94 | 22.27 |
| 500 | Room | 326.35 | 333.70 | 314.60 | 332.45 | 327.75 | 1 | 26.06 | 39.76 |
| 500 | Author | 331.05 | 327.55 | 318.95 | 312.20 | 294.25 | 8 | 29.30 | 41.32 |

With 10 sessions and the author key, one node raised throughput from 2 658 to 3 160.50 posts/s. With 500 sessions, one node reached 327.55 posts/s and eight nodes reached 294.25. The number of processes accessing the same SQLite file grows with the number of active nodes. One server still delivers to every client. The test measures the combined effect of write contention and broadcast work.

### Simultaneous burst

The number of participants limits concurrent posts. With 500 participants, each sends once without waiting for other posts to complete. The node still uses one channel, which multiplexes the concurrent calls.

| Sessions | Key | 0 | 1 | 2 | 4 | 8 | Used out of 8 | Other recipient p95, ms | All recipients p95, ms |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | Room | 1 729.50 | 1 252.50 | 1 260.50 | 1 243.50 | 1 236.00 | 1 | — | 0.89 |
| 1 | Author | 1 729.50 | 1 254.00 | 1 251.00 | 1 263.00 | 1 222.50 | 1 | — | 0.90 |
| 10 | Room | 2 770.00 | 3 185.50 | 3 086.00 | 2 568.50 | 3 191.00 | 1 | 3.98 | 4.11 |
| 10 | Author | 2 757.50 | 2 713.50 | 2 331.50 | 1 895.50 | 1 890.00 | 5 | 18.35 | 18.37 |
| 50 | Room | 2 702.50 | 2 855.50 | 2 886.50 | 2 645.00 | 2 696.50 | 1 | 32.78 | 42.83 |
| 50 | Author | 2 517.00 | 2 794.50 | 2 182.00 | 2 077.00 | 1 967.50 | 8 | 80.64 | 81.21 |
| 100 | Room | 1 884.00 | 2 160.50 | 2 145.00 | 2 299.50 | 2 116.50 | 1 | 84.00 | 102.91 |
| 100 | Author | 1 911.00 | 2 125.00 | 2 165.00 | 1 990.50 | 1 746.50 | 8 | 103.38 | 115.78 |
| 500 | Room | 435.15 | 479.25 | 477.55 | 431.35 | 488.45 | 1 | 979.09 | 1 019.19 |
| 500 | Author | 424.70 | 457.75 | 425.25 | 461.65 | 488.50 | 8 | 980.58 | 1 020.91 |

In a burst from 500 senders with the author key, eight separate nodes processed 488.50 posts/s. Response p95 was 245.9 ms and p95 to all recipients was 1 020.91 ms. With a window of eight posts, p95 to all recipients was 41.32 ms. The higher burst throughput came with longer queueing delays. Both figures matter for an interactive workload.

## Routing and queue microbenchmarks

The [routing](../../cluster/placement_benchmark_test.go) and [queue](../../rpc/events_test.go) benchmarks run outside network calls. Each combination ran eight times for 350 ms.

| Operation | ns/operation | Bytes/operation | Allocations |
| --- | ---: | ---: | ---: |
| No nodes | 22.66 | 0 | 0 |
| Select the least busy of eight nodes | 266.30 | 0 | 0 |
| Select one of eight nodes by key | 2 467.50 | 0 | 0 |
| Reserve and release a slot | 566.90 | 32 | 1 |
| Prepare the caller context | 210.00 | 336 | 2 |
| Serialize a 128-byte request | 1 579.00 | 1 088 | 18 |
| Create a queue for 64 values | 497.00 | 2 416 | 2 |
| Create a queue for 64 pointers | 184.40 | 624 | 2 |
| Create a queue for 512 pointers | 914.65 | 4 976 | 2 |

Chat uses queue capacity 512 per recipient. The microbenchmark measures queue creation and excludes the memory held by queued messages. The [stages series](final/full/medians.csv) measures 4 KiB records separately. Median MessagePack times were 10.23 µs for encoding and 18.03 µs for decoding. A full `CodecRoundtrip` took 59.81 µs and 89 allocations.

## Basic RPC, data, and computation

[BenchmarkWorkload](../../cluster/workload_benchmark_test.go) runs without SQLite. Time per operation in microseconds comes from six runs of 800 ms. The last column is the time added by remote execution relative to the monolith.

| Call | Monolith | Gateway without nodes | One node | Difference, µs |
| --- | ---: | ---: | ---: | ---: |
| Empty | 91.10 | 90.94 | 215.70 | +124.60 |
| DTO, 128 bytes | 100.24 | 100.00 | 230.91 | +130.66 |
| DTO, 16 KiB | 245.88 | 249.04 | 501.81 | +255.93 |
| DTO, 1 MiB | 5 471.56 | 5 420.50 | 11 730.67 | +6 259.11 |
| Stream, 64 KiB | 386.65 | 389.55 | 2 074.26 | +1 687.62 |
| 100 000 iterations | 231.41 | 231.56 | 364.22 | +132.81 |
| 1 000 000 iterations | 1 408.53 | 1 406.50 | 1 556.22 | +147.69 |

An empty RPC through a gateway without nodes makes 91 allocations, the same as the monolith. Delegation increases this to 205. In the stream test, delegation took about 5.36 times as long. Measure large DTO and stream throughput with the actual workload before moving that work to a node.

### When computation benefits from separate processes

[BenchmarkComputeProcesses](../../cluster/process_benchmark_test.go) uses 16 clients. The shared server and client process uses `GOMAXPROCS=2` and each separate node adds one Go processor. The total CPU budget therefore differs by configuration. Each combination ran seven times for 1.5 s. Columns 0, 1, 2, and 4 show RPCs/s for the corresponding node counts.

| Iterations per call | 0 | 1 | 2 | 4 | p99 with 0, ms | p99 with 4, ms |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | 25 967 | 15 947 | 15 346 | 15 452 | 1.92 | 2.66 |
| 10 000 | 22 352 | 15 567 | 15 398 | 15 099 | 2.09 | 2.67 |
| 25 000 | 18 554 | 12 856 | 15 397 | 15 058 | 2.31 | 2.69 |
| 50 000 | 14 600 | 9 510 | 15 155 | 14 961 | 2.66 | 2.69 |
| 75 000 | 11 996 | 7 279 | 13 508 | 15 160 | 3.06 | 2.63 |
| 100 000 | 10 140 | 5 902 | 11 383 | 15 098 | 3.46 | 2.64 |
| 250 000 | 5 257 | 2 753 | 5 521 | 10 536 | 6.47 | 3.10 |
| 500 000 | 2 917 | 1 397 | 2 911 | 5 860 | 11.88 | 4.22 |
| 1 000 000 | 1 547 | 740.4 | 1 494 | 3 044 | 22.77 | 6.85 |
| 2 000 000 | 797 | 390.7 | 761.4 | 1 551 | 45.57 | 13.09 |

On the tested grid, four nodes first exceeded local throughput at 50 000 iterations, by 2.47%. The difference reached 26.38% at 75 000 and about twice the local throughput at 250 000. One node with one Go processor was slower than local execution at all ten tested points. Where delegation pays off depends on the computation, CPU availability, message size, and network. The iteration counts apply only to this test function.

### Shared CPU budget across all participants

In `BenchmarkWorkloadParallel`, clients, server, and nodes share `GOMAXPROCS=8`. The request body is 128 bytes and extra computation is disabled. Each combination ran seven times for two seconds. The table shows median RPCs/s, with p99 in milliseconds in the final two columns.

| Clients | 0 nodes | 1 | 2 | 4 | 8 | p99 with 0 | p99 with 8 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 9 934 | 4 243 | 4 233 | 4 280 | 4 226 | 0.16 | 0.45 |
| 10 | 74 703 | 28 697 | 31 208 | 31 873 | 32 652 | 0.77 | 1.76 |
| 50 | 80 616 | 34 858 | 37 652 | 37 393 | 36 830 | 2.35 | 3.96 |
| 100 | 82 164 | 35 087 | 37 849 | 37 904 | 37 456 | 4.33 | 7.03 |
| 500 | 75 200 | 31 156 | 33 920 | 34 083 | 33 904 | 19.32 | 35.05 |

With 500 sessions, eight nodes reduced throughput of short calls by 54.91%. Local execution avoided two network crossings per call, and this test allocated the same total CPU budget to both modes.

## Authorization, tracing, and the historical chat version

The server's [active session check](https://github.com/v-grabko1999/seagull_example/blob/main/internal/service/sessions_test.go) takes 160.55 ns with zero allocations. The [Go call control](https://github.com/v-grabko1999/seagull_example/blob/main/test/integration/auth_benchmark_test.go) with a simplified permission check takes 7.15 ns directly and 16.75 ns through an interface, both with zero allocations. The same permission checked against SQLite takes 52.63 µs on the server and 54.16 µs on the node. Both make 27 allocations and zero network crossings for `Auth.Check`.

Tracing with event recording raised median local post time from 395.99 to 414.13 µs and allocations from 382 to 417. With separate Chat and Video nodes, time rose from 562.94 to 591.59 µs and allocations from 515 to 563.

In `ChatPlacement` with a separate Chat node, G2 took 474.72 µs for `Send128`, 608.25 µs for `History16`, and 1 962.63 µs for `Export16`. G3 took 542.53, 744.18, and 2 009.74 µs respectively. The full scenario with SQLite took longer even though the request went from six crossings to four. This test uses a different setup and duration from `PlacementBaseline` at the start of the report. Compare values within each test.

## Writing to ext4

### Chat control series

The runs used eight concurrent posts, 10 or 100 participants, and zero, one, or eight separate nodes. Each condition ran 500 ext4 writes six times. The tests used a temporary database file. The main series above used tmpfs.

| Sessions | Key | 0 | 1 | 8 | Used out of 8 | Other recipient p95, ms | All recipients p95, ms |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 10 | Room | 199.85 | 201.05 | 205.05 | 1 | 78.87 | 78.88 |
| 10 | Author | 531.45 | 205.15 | 154.20 | 5 | 191.57 | 191.58 |
| 100 | Room | 196.35 | 204.45 | 201.85 | 1 | 83.10 | 84.39 |
| 100 | Author | 233.65 | 201.15 | 147.55 | 8 | 231.65 | 231.76 |

With 100 sessions, an author key, and eight nodes, ext4 reached 147.55 posts/s compared with 1 042.15 on tmpfs. Even with no nodes and ten sessions, throughput varied from 199.85 to 531.45 posts/s between blocks in which the routing key should not affect executor choice. Sequential runs cannot separate storage state and background load from the effect of the key. This series covers 36 000 posts and 1 980 000 deliveries. The three full tmpfs matrices add 450 000 posts and 59 490 000 deliveries.

### Identical operations on ext4

To separate RPC changes from the shift to durable chat storage, all generations use the same SQLite write code and skip broadcasting. In the [first series](final/full/timed-rounds.csv), Go selected the operation count for each group using a 950 ms target. The [control series](final/full/fixed-rounds.csv) fixes each group at 500 operations. Each generation started first once in every three rounds. Across 24 rounds, there were 144 SQLite measurements and another 144 in memory. These 288 additional measurements are separate from the 2 991 main matrix measurements.

The table reports median mean time per operation over the rounds, in milliseconds. The final column shows the interval between the first and third quartiles of the control series.

| Mode | 8 rounds, ms | 24 rounds, ms | Middle 50% of rounds, ms |
| --- | ---: | ---: | ---: |
| G1, monolith | 1.518 | 5.019 | 4.930–5.075 |
| G2, monolith | 1.533 | 4.981 | 4.923–5.048 |
| G2, Chat on a node | 1.862 | 5.354 | 5.266–5.423 |
| G2, separate Auth and Chat | 2.092 | 5.602 | 5.508–5.676 |
| G3, monolith | 1.529 | 4.991 | 4.951–5.078 |
| G3, Chat with local dependencies | 1.667 | 5.177 | 5.084–5.233 |

In the control series, G3 Chat on a node took less time than G2 with one node in 19 of 24 rounds. The median paired change was **−212.00 µs (−3.92%)**. Against G2 with separate Auth and Chat, G3 was faster in all 24 rounds, with a median change of −451.13 µs (−8.01%). Against local G3, the node took longer in 18 of 24 rounds and added a median **148.54 µs (+2.96%)**. Local G3 was faster than local G1 in 12 rounds and slower in 12.

In the shorter series, remote G3 changed time by −9.73% relative to G2 with one node, −19.45% relative to G2 with two, and +10.43% relative to local G3. Both series show the same direction of change. Absolute latencies differ across all six configurations. The runs took place at different times and used different stopping criteria, so the operation count alone cannot explain the difference between columns.

Even in the first series, a G1 monolith ranged from 1.39 to 4.94 ms. Rotating generations distributes the effect of start order, while two runs in a round are still sequential. Percentages above are medians of relative changes within each round. Each paired time change was computed before taking the median. Disk latency variability limits how precisely these percentages apply to other devices.

[Timed paired changes](final/full/timed-paired.csv) · [Paired changes at 500 operations](final/full/fixed-paired.csv) · [Medians for all metrics](final/full/fixed-medians.csv) · [Benchstat report](final/full/fixed-benchstat.txt)

## CPU, memory, and blocking profiles

Four separate runs with [Go profiles](final/full/profiles.txt) cover local and remote `Chat.Send`, parallel RPCs without storage, and delivery to 100 clients through eight nodes. Profiling adds overhead, so its timings are excluded from the ordinary run latency estimates.

| Scenario | CPU share in `Syscall6` | Allocated byte share in `bytes.growSlice` |
| --- | ---: | ---: |
| Chat in the monolith | 14.22% | 10.63% |
| Chat on a node | 14.73% | 13.01% |
| Parallel RPCs | 18.79% | 20.09% |
| Chat delivery | 19.12% | 10.79% |

These are the direct (`flat`) profile shares. In the delivery run, `io.ReadAll` accounts for another 9.31% of allocated bytes. Waiting in `select` and channel receives dominates the blocking profile. It includes normal idle goroutines, so blocked time cannot be counted as wasted CPU. `Syscall6` alone does not identify whether a syscall concerns files or networking.

## Reproducing the historical full series

These commands record the benchmark environment at the time. It ran from `seagull-rpc` on Linux with `unshare` and locally available dependencies. The final measured chat checkout was built with `make server` before the benchmark. Set `HISTORY` to the [unchanged G1 and G2 snapshots](../benchmarks-locality/snapshots.sha256). Use separate new directories for `OUT` and `FIXED`. Set `BENCHSTAT` to the executable path if it is missing from `PATH`. In this run `/tmp` was tmpfs and `$HOME/.cache` was on ext4.

```sh
export GOMAXPROCS=8 TMPDIR=/tmp DISK_TMPDIR="$HOME/.cache"
export GOFLAGS=-buildvcs=false GOPROXY="file://$(go env GOMODCACHE)/cache/download"
export SEAGULL_BENCH_TRANSPORT=ws SEAGULL_BENCH_NODE_TRANSPORT=ws SEAGULL_BENCH_RATE=0
unset SMOKE
suite="$PWD/docs/benchmarks-locality"
unshare --user --map-root-user --net bash -ec 'ip link set lo up; exec "$@"' \
  suite bash "$suite/measure.sh" "$HISTORY/g1" "$HISTORY/g2" "$OUT"
node "$suite/paired.mjs" "$OUT" timed
unshare --user --map-root-user --net bash -ec 'ip link set lo up; exec "$@"' \
  fixed bash "$suite/repeat-disk.sh" "$HISTORY/g1" "$HISTORY/g2" "$FIXED"
```

The [main runner](../benchmarks-locality/measure.sh) preserves the snapshots, measures in temporary directories, saves raw output in `raw`, and runs [group validation](../benchmarks-locality/summarize.mjs) with `--check`. The [fixed-operation repeat](../benchmarks-locality/repeat-disk.sh) is a separate run. To compare binary size and startup, also run `node test/bench-deployment.mjs 7` in a pre-refactor application copy with its own SDK versions and an identical embedded PWA directory. Use a separate working copy so the original snapshot stays intact.
