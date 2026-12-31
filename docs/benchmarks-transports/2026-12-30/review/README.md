# Chat after the framework review

30 December 2026 · Go 1.27.5 · Linux amd64 · Xeon E5-2690 v4 · `GOMAXPROCS=8`

**9.000 publications, 4.500.000 deliveries, and zero errors.** Each of 18 runs published 500 messages to 500 Go clients, with eight worker processes and eight concurrent calls. All eight nodes handled requests in every run. Each message went to the sender and 499 other clients.

## Throughput and latency

| Transport | Publishes/s | Range over six runs | Deliveries/s | RPC p95, ms | Last delivery p95, ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| WebSocket | 291.00 | 282.3–305.8 | 145 516 | 25.20 | 40.10 |
| WebRTC | 135.20 | 129.6–148.6 | 67 609 | 63.81 | 111.55 |
| QUIC | 203.15 | 183.9–215.4 | 101 569 | 31.61 | 68.40 |

Each transport ran in six independent processes, one for each possible run order. The table reports medians, including the median of six run-level p95 values. Last delivery is the time until the slowest recipient receives a particular publication.

## Comparison with the preceding series

| Transport | Previous publishes/s | Change | CPU ms per publication | Allocated bytes per publication, before → after |
| --- | ---: | ---: | ---: | ---: |
| WebSocket | 276.85 | +5.1% | 27.22 | 3 393 519 → 2 346 946 |
| WebRTC | 142.75 | −5.3% | 58.98 | 5 293 693 → 4 499 875 |
| QUIC | 199.20 | +2.0% | 39.12 | 3 319 927 → 2 074 983 |

The [previous series](../README.md) used the same workload. Multiple framework changes landed between runs, including reuse of prepared broadcast payloads. Allocated bytes fell on all three paths. `B/op` counts allocation volume during one operation. It measures neither network frame size nor live heap. CPU and allocation figures cover the gateway and client process. Separate node processes keep their own counters.

Throughput ranges overlap for all three transports. All six earlier WebRTC values, from 136.1 to 146.8 publishes/s, fit within this series. That leaves too much uncertainty to attribute a rate difference to an individual change. WebSocket had the highest throughput and lowest latency on this loopback workload.

## Scope

- The [test harness](https://github.com/v-grabko1999/seagull_example/blob/main/test/integration/chat_parallel_benchmark_test.go) creates the local database, server, and nodes on one host. Each run uses a fresh Linux loopback namespace. The competing CPU workload was paused and restored around the series.
- User IDs are the routing keys. [Connection checks](https://github.com/v-grabko1999/seagull_example/blob/main/test/integration/transport_benchmark_test.go) verify the transport on both links. This benchmark holds those transports equal. A standard browser typically upgrades to WebRTC while its node uses QUIC.
- Timing starts with established sessions. It excludes connection setup, key history checks, Vue rendering, and Wails startup. Real PWA and Wails clients were [tested separately](../../../review.md).
- The [VPS lab](https://github.com/v-grabko1999/seagull_example/blob/main/test/vpslab/results/2026-12-30/README.md) measures constrained VMs and compression modes separately.

## Verify the measurements

Compare [raw samples](raw/) with [medians](medians.csv) in this directory.

```sh
sha256sum -c SHA256SUMS
python3 ../summarize.py raw | diff -u medians.csv -
```

To rerun from `seagull_example/` use Linux, Go, Node.js, iproute2, and available user and network namespaces. The [runner](https://github.com/v-grabko1999/seagull_example/blob/main/test/bench-transports.sh) builds the test server and node in a separate workspace with temporary keys. Control unrelated CPU load separately.

```sh
set -euo pipefail
out=$(mktemp -d)
export GOMAXPROCS=8 GOWORK=off GOFLAGS=-buildvcs=false
bash test/bench-transports.sh "$out/raw" balanced
python3 ../seagull-rpc/docs/benchmarks-transports/2026-12-30/summarize.py "$out/raw"
```
