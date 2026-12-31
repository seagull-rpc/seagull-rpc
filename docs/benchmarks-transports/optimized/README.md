# Chat throughput over WebRTC and QUIC

> These measurements describe an earlier revision. Links to relocated tests point to the current code. See the [refactoring checks](../../refactoring.md) and [matched runs](../../benchmarks-architecture/README.md) for the current layout and commands.

December 29, 2026 · Linux amd64 · Xeon E5-2690 v4 · Go 1.27.5 · loopback

**With eight concurrent publications, throughput increased 3.95× over WebRTC and 2.30× over QUIC.** Every publication had to reach all 500 participants. WebSocket remained the fastest on this host. Much of the improvement on all three transports came from shared fan-out logic.

## 500 participants and eight workers

Each row reports medians over five runs. RPC p95 measures the time from the start of `Chat.Send` to the reply at the sender. Last-delivery p95 measures the time to the last recipient. Each publisher starts the next operation after both conditions hold. The table uses the median of the five run-level percentiles.

| Transport | Build | Publications/s | Deliveries/s | RPC p95, ms | Last delivery p95, ms | CPU, µs/delivery | Bytes allocated/delivery |
|---|---|---:|---:|---:|---:|---:|---:|
| WebRTC | Baseline | 37.04 | 18 518 | 98.9 | 286.1 | 426.3 | 88 805 |
| WebRTC | Transport only | 60.81 | 30 405 | 61.2 | 174.1 | 262.9 | 19 195 |
| WebRTC | All changes | **146.2** | **73 079** | 61.6 | **106.8** | 109.2 | 11 532 |
| QUIC | Baseline | 90.25 | 45 127 | 27.9 | 119.3 | 176.9 | 7 837 |
| QUIC | Transport only | 93.51 | 46 753 | 25.8 | 114.0 | 171.0 | 7 691 |
| QUIC | All changes | **207.7** | **103 857** | 30.8 | **73.9** | 76.6 | 6 535 |
| WebSocket | Baseline | 148.1 | 74 041 | 23.3 | 68.1 | 107.6 | 8 142 |
| WebSocket | All changes | **280.2** | **140 096** | 27.8 | **44.1** | 56.4 | 7 223 |

- **WebRTC** gained 64% in publications per second from transport changes alone. With all changes, allocated bytes per delivery fell 87%, CPU per delivery fell 74% and last-delivery p95 fell 63%.
- **QUIC** gained 3.6% in the transport-only median. Five repetitions are insufficient to estimate a small difference reliably. The largest change came from fewer event and acknowledgement exchanges. In the full build CPU per delivery fell 57% and last-delivery p95 fell 38%.
- **WebSocket** throughput rose 1.89× from the shared RPC changes. The transport code stayed the same, so this comparison uses two builds.
- **Sender latency** rose under maximum load with eight publishers. RPC p95 increased by 2.8 ms on QUIC and 4.5 ms on WebSocket. In this mode, faster delivery lets the next request start sooner. A fixed-rate control follows below.

[Individual runs](runs.csv) · [Medians and ranges](medians.csv) · [Baseline by topology](../../benchmarks-transports.md)

## Sources of the improvement

1. The [WebRTC adapter](../../../channel/seagull/transport/webrtc/chunk_stream.go) allocates 16 KiB on the first read. Subsequent reads reuse the buffer, draining the remainder of the previous message first. Concurrent readers synchronize access. Bytes received with an error reach the caller before the error.
2. The [stream writer](../../../channel/seagull/transport/stream.go) combines the five-byte header with the first part of the payload in a block of up to 16 KiB. A small frame needs one write. For a large frame the cleared block returns to the pool before the writer sends the remainder directly. A single stream write can produce multiple network packets.
3. [QUIC over ICE](../../../channel/seagull/transport/quic/ice_packet_conn.go) compares the port, IPv6 zone and IP for the selected pair on each send. UDP addresses no longer require string formatting. The check still applies when the selected ICE pair changes.
4. The [recipient queue](../../../rpc/delivery.go) takes up to eight available events and waits for one acknowledgement. A single queued event goes out immediately. [Go](../../../rpc/batch.go) and [TypeScript](https://github.com/v-grabko1999/seagull-rpc-ts/blob/main/src/rpc-runtime.ts) run the handlers in order. The [decoder](../../../serialization/messagepack/messagepack.go) retains nested MessagePack arguments until the type is known. Nested calls use the existing worker goroutine.

**Upgrade the server, workers and clients together.** The measured revision used the ordered batch call with `OrderedEvents: true` and a `{Delivered: N}` reply. The current method is `Seagull.Batch`. The batch has a four-second deadline and stops on the first error. A missing or incomplete acknowledgement ends the session. An oversized batch can fall back to individual calls only on a local error guaranteeing `NotSent()`. The [fan-out rules](../../protocol.md#78-in-process-events) are separate from parallel `CallBatch` calls.

### Groups and frames

[Additional counters](groups.csv) were collected separately from the timed runs, once per transport. A group of one is a normal call. In each row the sum of group sizes is 250,000.

| Transport | Event calls before | After | Events/call | Stream frames after | Stream writes after |
|---|---:|---:|---:|---:|---:|
| WebRTC | 250 000 | 83 149 | 3,01 | 167 798 | 167 798 |
| QUIC | 250 000 | 86 671 | 2,88 | 174 842 | 174 842 |
| WebSocket | 250 000 | 101 365 | 2,47 | — | — |

The initial WebRTC and QUIC profiles each recorded 501,500 frames and 1,003,000 stream writes. The stream counter also includes replies and service calls in the gateway and client process. WebSocket has its own frame boundaries. The Linux median for outgoing UDP datagrams per 500 publications fell from 824,281 to 253,428 on WebRTC and from 514,885 to 177,777 on QUIC.

### CPU profiles and microbenchmarks

In separate [CPU profiles](cpu.csv), WebRTC consumed 106.24 → 26.56 CPU seconds per 250,000 deliveries. Garbage collection accounted for 34.69 → 3.94 seconds and transport stacks for 47.98 → 12.89 seconds. QUIC used 43.86 → 18.82 seconds in total, including 23.12 → 8.01 seconds in the transport. CPU time covers all cores in the process. Each sample belongs to one category, with garbage collection taking precedence. One profiled run per combination before and after the changes was excluded from the medians.

| Operation | ns before → after | Bytes before → after | Allocations before → after |
|---|---:|---:|---:|
| Read a header and payload from one DataChannel message | 2 860 → 77.1 | 16 576 → 0 | 2 → 0 |
| Write 187 bytes of data and a 5-byte header | 80.5 → 74.4 | 5 → 0 | 1 → 0 |
| Compare two ICE UDP addresses | 275.9 → 15.9 | 64 → 0 | 6 → 0 |

[Four microbenchmark repetitions](micro.csv) measured the adapter on a simulated channel and address comparison. After warm-up, each small frame uses one DataChannel message instead of two. The chat benchmark includes the full network stack and allocations for received RPCs.

## Control runs

Each combination ran once. Allowing only one publication in flight prevents grouping across publications. In a burst all 500 participants can send one message simultaneously.

| Transport | Serial publications/s, before → after | Serial last delivery p95, ms | Burst publications/s after | Burst last delivery p95, ms |
|---|---:|---:|---:|---:|
| WebRTC | 33,38 → 46,35 | 70,1 → 41,2 | 246,0 | 2 028 |
| QUIC | 78,7 → 80,7 | 13,9 → 13,3 | 303,3 | 1 643 |
| WebSocket | 121,2 → 127,2 | 16,2 → 16,0 | 396,6 | 1 247 |

The mixed run used WebRTC for clients, QUIC for workers and eight active publications. It achieved **137.0 publications/s**, 68,519 deliveries/s and 104.7 ms last-delivery p95. Go clients produced the load using the browser and worker transport choices.

### Fixed publication rate

In [18 additional runs](paced.csv) each transport used the same target rate before and after. All 4,500,000 deliveries succeeded. Each value is the median of three runs per build. Rates differ between transports, so compare values within a row.

| Transport | Target publications/s | RPC p95, ms | Scheduled start to reply p95, ms | Last delivery p95, ms |
|---|---:|---:|---:|---:|
| WebRTC | 25 | 28,62 → 4,92 | 29,36 → 5,56 | 87,49 → 41,32 |
| QUIC | 60 | 16,72 → 13,13 | 17,48 → 16,61 | 39,99 → 39,30 |
| WebSocket | 100 | 5,33 → 6,11 | 6,47 → 6,95 | 17,08 → 17,90 |

The schedule uses a common start time. A publication waits when all eight publishers are busy. `lag_p95_ms` includes this wait and scheduler delay. `scheduled_p95_ms` uses the individual intervals from scheduled start to reply. The original runs used a test overlay. Use `SEAGULL_BENCH_RATE` for the same pacing mode.

At 60 publications/s on QUIC the median response p95 did not grow, even though peak throughput improved. Last delivery changed little. WebSocket p95 was slightly higher in both comparisons. Small differences require longer series.

## Method

- The setup used a Linux network namespace with only `lo`, SQLite on tmpfs, Go 1.27.5, Pion WebRTC v4.2.20 and quic-go v0.61.0. Background CPU mining was paused during measurement.
- The 500 Go clients and gateway shared a process with `GOMAXPROCS=8`. Eight separate `chat` worker binaries each used `GOMAXPROCS=1`. The gateway routed by user. CPU, allocation and GC metrics cover the parent process. Allocated bytes include memory freed during the interval.
- Connection, login and upgrade from WebSocket to the requested transport happened before the timer started. The harness checked the active transport and switch counter at both ends of the timed interval to detect fallback. In a regular application the server initiates WebRTC for the browser and QUIC for Wails and workers.
- Every run published 500 messages, one from each participant, with 499 other recipients and the sender. Checks covered responses, recipients, identifiers, content, duplicates, all eight workers, one remote call per publication, 500 rows in SQLite and `PRAGMA integrity_check`.
- The three builds captured the original working tree (`baseline`), transport changes (`transport`) and all RPC changes (`full`). The five rounds varied the order of builds and transports. Throughput runs excluded the race detector and profiler. A Go overlay gathered additional process and network counters outside the timer.
- The 40 main and ten control runs in `runs.csv` covered 25,000 publications and **12,500,000 verified deliveries without application errors**. Kernel counters include TCP retransmissions. Separate files cover fixed-rate results, profiles and group counters.
- Chrome verified the order of 12 events with slow handlers after migration to WebRTC. The PWA scenario included worker loss and server restart. In Wails over QUIC, messages persisted exactly once before and after stopping the `chat-video` worker. Throughput figures exclude these functional checks.

These measurements cover single-host communication. WAN, TURN, mobile networks, real browser load and packet loss require separate measurements.

## Reproducing the results

From `seagull_example` on Linux with unprivileged network namespaces and `iproute2`, run the following in Bash after initializing a disposable checkout. The commands measure the current revision. The CSV files preserve historical values.

```bash
set -euo pipefail
work=$(mktemp -d /tmp/chat-optimized.XXXXXXXX)
node test/prepare-bench.mjs "$work"
export SEAGULL_BENCH_SIGNER_DIR="$work/seagull_example"
export GOMAXPROCS=8 SEAGULL_BENCH_MAX_CLIENTS=500 SEAGULL_BENCH_MAX_NODES=8
export SEAGULL_BENCH_NODE_BIN="$SEAGULL_BENCH_SIGNER_DIR/bin/seagull-node-chat"
export SEAGULL_BENCH_INFLIGHT=8 SEAGULL_BENCH_RATE=0
for n in 1 2 3 4 5; do
  for profile in ws quic webrtc; do
    export SEAGULL_BENCH_TRANSPORT="$profile" SEAGULL_BENCH_NODE_TRANSPORT="$profile"
    unshare --user --map-root-user --net bash -ec 'ip link set lo up; exec "$@"' bench \
      "$SEAGULL_BENCH_SIGNER_DIR/bin/client.test" -test.run='^$' -test.benchmem -test.benchtime=500x \
      -test.bench='^BenchmarkChatSendProcesses$/^clients=500$/^nodes=8$/^key=user$' \
      -test.timeout=3m | tee "$work/$n-$profile.txt"
  done
done
```

Set `SEAGULL_BENCH_INFLIGHT=500` for a burst or `1` for serial execution. For fixed-rate tests, leave eight publishers active and set `SEAGULL_BENCH_RATE` to the target in the table. Clean up the temporary project under `$work` after saving the results. For a mixed run, set `SEAGULL_BENCH_TRANSPORT=webrtc` and `SEAGULL_BENCH_NODE_TRANSPORT=quic`.

Run the microbenchmarks from `seagull-rpc`.

```bash
GOMAXPROCS=8 go test -run '^$' -bench 'Benchmark(ChunkStreamRead|DataChannelWriteFrame|SelectedICEAddress)$' \
  -benchmem -count=4 -benchtime=500ms ./channel/seagull/transport/{webrtc,quic}
```
