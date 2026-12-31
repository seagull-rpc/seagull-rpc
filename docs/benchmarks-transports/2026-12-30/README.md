# Chat after the Wails and role changes

30 December 2026 · Linux amd64 · Xeon E5-2690 v4 · Go 1.27.5 · `GOMAXPROCS=8`. The clients and server shared a single host in an isolated network namespace with loopback enabled. Eight worker processes used a local SQLite database. The background CPU workload was paused for the run and verified after it resumed.

## Results

Each of 18 runs published 500 messages to 500 participants, with eight requests in flight. The aggregate was **9.000 publications, 4.500.000 deliveries, and zero errors**. All eight nodes participated in each run. One remote publication used four network legs for request and response.

| Transport on both links | Median publishes/s | Range over six runs | Deliveries/s | RPC p95, ms | Last delivery p95, ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| WebSocket | **276.85** | 259.9–297.3 | 138 443 | 27.72 | 43.98 |
| WebRTC | **142.75** | 136.1–146.8 | 71 363 | 59.62 | 104.81 |
| QUIC | **199.20** | 179.0–208.3 | 99 600 | 33.86 | 74.92 |

Each cell reports the median across six processes. For p95, this is the median of six run-level percentiles. Last delivery measures the slowest recipient of each publication. See [raw samples](raw/), [medians](medians.csv), and [checksums](SHA256SUMS).

The client, server, and node in this series used `github.com/pion/interceptor v0.1.54`. With v0.1.53 the [preceding 18 runs](previous/medians.csv) produced 274.65 publishes/s for WebSocket, 144.60 for WebRTC, and 204.85 for QUIC. The ranges overlap. The two series confirm that the workload completes but do not isolate the effect of the library update.

The [benchmark](https://github.com/v-grabko1999/seagull_example/blob/main/test/integration/chat_parallel_benchmark_test.go) resumes the session and reads history before timing. [Route checks](https://github.com/v-grabko1999/seagull_example/blob/main/test/integration/transport_benchmark_test.go) verify the active transport and epoch on both ends of each client session as well as the route to each node. Run order covers all six permutations.

Go clients generated the load. The measurements exclude Vue rendering, WebView startup, connection setup, and an external network. In a standard deployment the server offers WebRTC to browsers and QUIC to Wails clients and nodes. This test uses the same transport on both links. See the [paired optimization runs](../optimized/README.md) and [architecture comparison](../../benchmarks-architecture/README.md).

## Reproducing the results

In this directory run `sha256sum -c SHA256SUMS` and `python3 summarize.py | diff -u medians.csv -`. For the previous series run `python3 summarize.py previous/raw | diff -u previous/medians.csv -`. The script checks publications, deliveries, active nodes, requests in flight, network legs, and errors on every row. To collect a new series start in `seagull_example` with the generated clients up to date. Use Linux, Bash, Go, Node.js, `unshare`, `ip`, and permission to create an isolated network namespace.

```sh
set -euo pipefail
out=$(mktemp -d)
export GOWORK=off GOMAXPROCS=8 GOFLAGS=-buildvcs=false
bash test/bench-transports.sh "$out/raw" balanced
python3 ../seagull-rpc/docs/benchmarks-transports/2026-12-30/summarize.py "$out/raw"
```
