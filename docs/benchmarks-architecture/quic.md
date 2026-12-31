# QUIC follow-up after the architecture refactor

In the [rerun on the final revision](README.md#rerun-on-the-final-revision), median QUIC throughput with 500 participants fell from 210.40 to 205.35 posts/s. At a fixed 60 posts/s, CPU cost rose by 2.74% again in the longer control series. This follow-up isolates node binaries, checks whether the difference survives recompilation of the test process, and profiles where the parent process spends CPU time.

The QUIC source files and the `quic-go` version were identical between these two revisions. The [comparison against the revision before transport optimization](../benchmarks-transports/optimized/README.md) is a separate experiment. In both variants here, the server and Go clients run in one parent process with `GOMAXPROCS=8`. That process handles authorization, dispatch, and broadcast. Eight child processes run Chat, each with `GOMAXPROCS=1`. The parent CPU figures exclude the children.

## Swapping one binary at a time

Each combination runs eight times. Each of the four combinations starts first, second, third, and fourth twice. Each run sends 500 messages and verifies 250 000 deliveries. Both revisions use the same chat contract and SQLite schema, and both support the new ordered event format. Compatibility is established for these two specific builds.

| Server and Go clients | Nodes | Posts/s | CPU, ms/post | RPC p95, ms | All recipients p95, ms |
| --- | --- | ---: | ---: | ---: | ---: |
| Before | Before | 212.10 | 37.56 | 31.77 | 70.30 |
| Before | After | 208.15 | 38.25 | 31.61 | 74.65 |
| After | Before | 206.20 | 38.61 | 35.00 | 71.71 |
| After | After | 205.15 | 38.84 | 33.22 | 72.21 |

**Replacing only the nodes with the older binaries left throughput below the earlier build.** With the newer parent process, the swap changed throughput from 205.15 to 206.20 posts/s (p=0.959). With the older parent, it changed throughput from 208.15 to 212.10 (p=0.152). Swapping the parent process alone changed throughput from 212.10 to 206.20 with the older nodes (p=0.065), and from 208.15 to 205.15 with the newer nodes (p=0.699). The parent process contains both the client and server, so this experiment cannot distinguish changes to those components. With the older nodes, changing the parent raised response p50 from 15.69 to 16.22 ms (+3.42%, p=0.001).

In another eight pairs, the test binaries were rebuilt with optional profiling support, and profiling stayed disabled for the control runs. Each revision used its own nodes. Throughput went from 208.25 to 204.10 posts/s (−1.99%, p=0.005), and CPU cost went from 38.21 to 38.98 ms/post (+2.03%, p=0.003). The sign of the effect held after recompilation. See [all benchstat comparisons](final/quic/benchstat.txt). Interpret individual p-values cautiously given the number of comparisons.

## Where the parent process spends CPU time

Each revision has six separate profiles at full load and six at a target of 60 posts/s. Sampling starts after registration, migration, history reads, node setup, and allocation of measurement arrays. It ends once senders have their replies and all participants have their events. Allocation comparisons use memory snapshots taken after forced garbage collection before and after that interval. Profiling affects execution, so the main series excludes these runs.

The table reports the median total CPU seconds in the parent process for **one run with 250 000 deliveries**. Each stack is assigned to one category in this order: GC, transport, scheduler, other. The median is calculated separately for each column, so the sum can differ from the median total.

| Load | Total | GC | Transport | Scheduler | Other |
| --- | ---: | ---: | ---: | ---: | ---: |
| Before, full window | 18.815 | 1.680 | 7.895 | 0.680 | 8.595 |
| After, full window | 19.190 | 1.530 | 8.035 | 0.805 | 8.815 |
| Before, 60/s | 42.440 | 2.770 | 21.485 | 2.380 | 15.895 |
| After, 60/s | 43.300 | 2.855 | 22.140 | 2.465 | 15.910 |

At 60 posts/s, fewer messages are typically queued together. The same 500 posts take about 8.3 s of wall-clock time, compared with about 2.4 s at a full window. The median number of UDP datagrams sent went from 522 115 to 522 834 at 60/s and from 177 638 to 179 363 at a full window. The timings include background session work and connection maintenance. Across all 24 profiled runs, the Linux UDP counters `InErrors`, `SndbufErrors`, and `RcvbufErrors` stayed unchanged in the test namespace. That observation applies only to the test network.

| Transport stack group | Full window, before → after, s | 60/s, before → after, s |
| --- | ---: | ---: |
| `quic-go` packet processing | 3.365 → 3.555 | 9.010 → 9.410 |
| QUIC send queue | 1.950 → 1.860 | 5.365 → 5.575 |
| Writing RPC frames | 0.345 → 0.385 | 0.920 → 1.180 |
| Reading RPC frames | 0.415 → 0.470 | 1.010 → 1.075 |
| ICE receive loop | 1.120 → 1.120 | 3.090 → 3.015 |
| QUIC listener | 0.605 → 0.660 | 1.725 → 1.695 |

At the target of 60 posts/s, the largest increases appear in packet processing, frame writes, and the send queue. Both revisions had a median of 13 GC cycles. Under profiling, CPU cost per post rose by 2.08% (p=0.004). Response p95 went from 9.83 to 12.79 ms and delivery p95 from 28.53 to 36.92 ms. Latency differed much less in the 12 control pairs with profiling disabled. No single function or code change was established as the cause of the difference.

## Historical reproduction

The [72 individual runs](final/quic/observations.csv), [medians](final/quic/medians.csv), [profiling counters](final/quic/profile-runs.csv), [CPU categories](final/quic/cpu-groups.csv), and [transport breakdown](final/quic/transport-groups.csv) are retained. In the summary, `plain` identifies the original binaries, `disabled` identifies rebuilt binaries with collection disabled, and `cpu` identifies the separate profiles. `rate=0` means a full window. Every run verifies all eight nodes, one remote execution per post, four crossings, and every delivery. The series covers 36 000 posts and 18 million deliveries.

The commands below record how this benchmark ran. Use the same two archived working copies and the `OUT` directory produced by [measure.sh](measure.sh), which holds binaries for both revisions. Set a fresh `QUIC_OUT` directory. From the recorded `seagull-rpc` checkout, the run requires Linux, Go with `pprof`, Python 3.10+, `benchstat`, `unshare`, and `ip`. Pass only binaries from builds you have verified.

```sh
driver="$PWD/docs/benchmarks-architecture/testdata/quic"
export TMPDIR=/tmp GOMAXPROCS=8
python3 "$driver/diagnose.py" "$OLD/seagull_example" \
    "$NEW/seagull_example" "$OUT" "$QUIC_OUT"
python3 "$driver/report.py" "$QUIC_OUT"
```

The [diagnostic scenario](testdata/quic/diagnose.py) uses a temporary `go test -overlay` to add [data collection](testdata/quic/window.go) only to the diagnostic binary. The [classifier](testdata/quic/analyze.py) expects Go 1.27 `pprof` output. The [report script](testdata/quic/report.py) checks that the series is complete and produces the CSV files and comparisons.
