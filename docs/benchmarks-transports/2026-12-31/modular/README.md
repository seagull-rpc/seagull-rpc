# Chat performance across the channel refactor

31 December 2026 · Linux amd64 · Intel Xeon E5-2690 v4 · Go 1.27.5 · `GOMAXPROCS=8`

For 500 participants, each completed call delivered one event to the author and one to each of the other 499 clients. The paired comparison completed **18,000 posts and 9,000,000 deliveries**. An extended WebSocket check completed another **30,000 posts and 15,000,000 deliveries**. All 48 timed Go runs reported zero errors. Each used eight workers and one remote reservation per post.

## Matched comparison

The baseline is a saved working tree from before the logical channel and instrumentation refactor. The candidate uses the new channel API, shared broadcast encoding and separate message envelopes. Both trees ran on the same host during this session. The figures from [the previous day](../../2026-12-30/review/README.md) were collected separately.

| Path on both links | Before, posts/s | After, posts/s | Change | After, deliveries/s | Last delivery p95 before → after, ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| WebSocket | 229.05 | 235.35 | +2.8% | 117,681 | 63.42 → 72.36 |
| WebRTC | 131.85 | 137.00 | +3.9% | 68,517 | 107.76 → 103.32 |
| QUIC | 173.35 | 187.35 | +8.1% | 93,691 | 77.62 → 73.65 |

Each cell is a median across six runs. Each run timed 500 calls. A percentile column is the median of the six run-level percentiles. Last delivery measures the wait for the slowest participant in each publication. The rate ranges overlap for each pair, so an individual run may favor either build.

| Path | RPC p95, ms | CPU ms/post | Allocated bytes/post | Allocations/post | Goroutines |
| --- | ---: | ---: | ---: | ---: | ---: |
| WebSocket | 49.27 → 60.53 | 33.99 → 32.83 | 2,726,460 → 2,298,858 | 35,093 → 32,856 | 9,091 → 8,082 |
| WebRTC | 69.52 → 67.83 | 60.45 → 58.24 | 4,906,657 → 4,628,067 | 72,845 → 69,114 | 30,259 → 29,250 |
| QUIC | 50.48 → 48.71 | 45.99 → 42.46 | 2,306,701 → 2,032,516 | 32,308 → 28,889 | 18,655 → 17,646 |

The [Linux CPU counter](https://github.com/v-grabko1999/seagull_example/blob/main/test/integration/cpu_linux_test.go) covers the process running the clients, gateway and test harness. The worker processes are separate. Allocation and goroutine counts also refer to the benchmark process. These numbers cannot be used as gateway-only resource costs.

## Longer WebSocket check

The short runs showed worse p95 latency over WebSocket. We repeated six pairs with 2,500 posts each, alternating the build that ran first. This follow-up also included the change to stop a standalone endpoint when its parent context ends.

| Metric | Previous | Candidate |
| --- | ---: | ---: |
| Posts/s | 233.80 | 253.20 |
| RPC p95, ms | 55.72 | 54.00 |
| Last delivery p95, ms | 70.17 | 67.90 |
| CPU ms/post | 33.35 | 30.72 |
| Allocated bytes/post | 2,726,392 | 2,270,255 |

The p95 increase did not repeat in the longer runs. Both series are included. No latency improvement is assumed for other message sizes or real networks. The WebSocket reader keeps a 1,536-byte scratch buffer per frame connection. It copies the small returned payload so that another read cannot overwrite it. Large frames use a separately allocated buffer whose capacity may exceed the payload length.

## Browser measurement

[Chrome 159](chrome.csv) ran eight browser clients with 32 warm-up posts and 512 measured posts each round, using a single QUIC worker. The test verified 4,096 timed deliveries in each of six runs. It checked the SQLite row count and unique operation IDs. The median across three runs on each path was as follows.

| Browser path | Posts/s | RPC p95, ms | Last delivery p95, ms |
| --- | ---: | ---: | ---: |
| WebSocket | 475.40 | 28.70 | 31.70 |
| WebRTC | 462.05 | 32.60 | 35.20 |

These are [renderer measurements](https://github.com/v-grabko1999/seagull_example/blob/main/test/integration/browser_delivery_test.go) with eight recipients. They use a different workload from the Go table. WebRTC is the standard browser upgrade. QUIC is used by Go clients, including Wails, and by the worker in this browser test.

## Building and starting the application

The [deployment check](https://github.com/v-grabko1999/seagull_example/blob/main/test/bench-deployment.mjs) ran a warm-up followed by [two recorded rounds](deployment.csv). Each round used the same embedded UI and temporary public key for the monolith and the worker-enabled build. The test checked the linked services, CLI and direct Go builds, readiness of all three worker profiles, open database handles and SQLite integrity on shutdown. Each of the ten measured processes held one database handle at readiness. Two warm runs are useful for checking placement and startup, with limited evidence about build time.

## Method and reproduction

- [The process benchmark](https://github.com/v-grabko1999/seagull_example/blob/main/test/integration/chat_parallel_benchmark_test.go) ran with eight calls in flight, 500 connected Go clients, eight worker processes, routing by user ID and a temporary SQLite database. Client and worker links used the indicated path. Login, connection negotiation, migration and history reads complete before timing starts.
- Every run used a fresh Linux loopback namespace and disposable credentials. Competing CPU mining was paused for the measurements and restored afterwards. A preliminary run interrupted by a change of background load was discarded before starting the series.
- Across rounds the path order covered all six permutations. Within each path the two builds ran consecutively. The previous build ran first in odd rounds and the candidate first in even rounds. The long WebSocket sample used the same alternation.
- The [Go rows](raw/), [baseline](previous/raw/), [longer runs](ws-2500/) and [browser CSV](chrome.csv) are the recorded evidence. The baseline was an unpublished local snapshot. A new checkout can reproduce the workload and verify the saved results.

Verify these files from this directory.

```sh
sha256sum -c SHA256SUMS
python3 verify.py | diff -u paired.csv -
```

Run the current implementation from the [chat checkout](https://github.com/v-grabko1999/seagull_example). The balanced test requires Linux user and network namespaces. The Chrome test requires the browser dependencies in the [test guide](https://github.com/v-grabko1999/seagull_example/blob/main/test/README.md).

```sh
out=$(mktemp -d)
node test/bench-deployment.mjs 2 > "$out/deployment.csv"
GOMAXPROCS=8 bash test/bench-transports.sh "$out/raw" balanced
python3 ../seagull-rpc/docs/benchmarks-transports/2026-12-30/summarize.py "$out/raw"
SEAGULL_BROWSER_ROUNDS=3 go test -count=1 -timeout=8m -v -run '^TestBrowserChatDelivery$' ./test/integration
```
