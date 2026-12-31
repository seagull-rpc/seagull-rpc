"""Recheck regressions or compare client transports with a fixed QUIC worker.

Run after measure.sh against its own trusted output. Only loopback is enabled.
"""
import argparse
import csv
from itertools import permutations
import os
from pathlib import Path
import shutil
from statistics import median
import subprocess

# Verify all eight placements with the same, longer Send128 workload.
PLACEMENTS = {name.capitalize() + "Send128": name for name in (
    "mono", "idle", "video", "chat", "separate", "both", "replicas", "busy"
)}
LOCAL = {"mono", "idle", "video", "busy"}

# Client transport, worker transport, scheduled posts/s and pairs.
CASES = {
    **{name: ("ws", "ws", 0, 12) for name in PLACEMENTS},
    "PacedQUIC": ("quic", "quic", 60, 12),
    "WSToQUIC": ("ws", "quic", 0, 6),
    "WebRTCToQUIC": ("webrtc", "quic", 0, 6),
}


def run_case(dest, build, case, pair, transport, node, rate=0, *, clients=500, nodes=8, label=None):
    binary = dest.parent / (build + "-bench")
    side = label or build
    placement = PLACEMENTS.get(case)
    if placement:
        iterations = 1000
        benchmark = f"ChatPlacement/{placement}/Send128"
        remote = int(placement not in LOCAL)
        expected = {"local/op": 1 - remote, "remote/op": remote, "hops/op": 2 + 2 * remote}
    else:
        iterations = 500
        benchmark = f"ChatSendProcesses/clients={clients}/nodes={nodes}/key=user"
        expected = {"deliveries/op": clients, "recipients/op": clients - 1,
                    "inflight-max": 8, "nodes-used": nodes, "remote/op": 1, "rpc-hops/op": 4}
    env = dict(os.environ, GOMAXPROCS="8", SEAGULL_BENCH_MAX_CLIENTS="500",
               SEAGULL_BENCH_MAX_NODES="8", SEAGULL_BENCH_INFLIGHT="8",
               SEAGULL_BENCH_TRANSPORT=transport, SEAGULL_BENCH_NODE_TRANSPORT=node,
               SEAGULL_BENCH_RATE=str(rate),
               SEAGULL_BENCH_NODE_BIN=str(binary / "chat"))
    cmd = ["unshare", "--user", "--map-root-user", "--net", "bash", "-ec",
           'ip link set lo up; exec "$@"', "bench", str(binary / "app.test"),
           "-test.run=^$", "-test.bench=^Benchmark" + benchmark.replace("/", "$/^") + "$",
           "-test.benchmem", f"-test.benchtime={iterations}x", "-test.timeout=3m"]
    log = dest / f"{case}-{pair}-{side}.log"
    print(case, pair, side, flush=True)
    with log.open("x") as stream:
        subprocess.run(cmd, env=env, stdout=stream, stderr=subprocess.STDOUT, check=True)
    lines = log.read_text().splitlines()
    rows = [row for row in lines if row.startswith("Benchmark")]
    if "PASS" not in lines or len(rows) != 1 or any("FAIL" in row for row in lines):
        raise ValueError(log)
    name, count, *stats = rows[0].split()
    if name != "Benchmark" + benchmark + "-8" or int(count) != iterations:
        raise ValueError(log)
    data = dict(zip(stats[1::2], map(float, stats[::2]), strict=True))
    if data.get("target-RPC/s", 0) != rate:
        raise ValueError((log, data))
    if data["errors"] or any(data[k] != v for k, v in expected.items()):
        raise ValueError((log, data))
    return dict(test=case, phase=side, pair=pair, iterations=iterations, **data)


def recheck(out):
    dest = out / "recheck"
    dest.mkdir()
    sides = ("before", "after")
    cases = list(CASES)
    results = []
    for pair in range(1, 1 + max(v[-1] for v in CASES.values())):
        order = cases if pair % 2 else reversed(cases)
        for case in order:
            transport, node, rate, repeats = CASES[case]
            if pair > repeats:
                continue
            for side in sides if (cases.index(case) + pair) % 2 else reversed(sides):
                results.append(run_case(dest, side, case, pair, transport, node, rate))
    summarize(dest, results, sides)


def scale(out):
    dest = out / "scale"
    dest.mkdir()
    channels = ("ws", "webrtc", "quic")
    counts = (10, 100, 500)
    results = []
    # Balance all six possible transport orders at each size.
    for pair, order in enumerate(permutations(channels), start=1):
        for clients in counts if pair % 2 else reversed(counts):
            for channel in order:
                results.append(run_case(dest, "after", f"Clients{clients}", pair, channel,
                                        "quic", clients=clients, nodes=1, label=channel))
    summarize(dest, results, channels)


def summarize(dest, results, sides):
    with (dest / "observations.csv").open("w", newline="") as output:
        fields = list(dict.fromkeys(k for row in results for k in row))
        table = csv.DictWriter(output, fields, lineterminator="\n")
        table.writeheader()
        table.writerows(results)
    metrics = ["ns/op", "RPC/s", "cpu-ns/op", "p95-ns", "rpc-p95-ns",
               "delivery-p95-ns", "B/op", "allocs/op"]
    for side in sides:
        with (dest / (side + ".stats")).open("w") as stream:
            for row in results:
                if row["phase"] == side:
                    print("Benchmark" + row["test"] + "-8", row["iterations"],
                          " ".join(f"{row[k]} {k}" for k in metrics if k in row), file=stream)
    for case in dict.fromkeys(r["test"] for r in results):
        for key in metrics:
            samples = [[r[key] for r in results if r["phase"] == side and r["test"] == case
                        and key in r] for side in sides]
            if all(samples):
                print(case, key, *map(median, samples))
    benchstat = os.environ.get("BENCHSTAT") or shutil.which("benchstat")
    if benchstat:
        with (dest / "benchstat.txt").open("w") as output:
            files = [side + ".stats" for side in sides]
            subprocess.run([benchstat, *files], stdout=output, cwd=dest, check=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("out", type=Path, help="output directory of measure.sh")
    parser.add_argument("--scale", action="store_true", help="vary clients, keep one QUIC node")
    args = parser.parse_args()
    (scale if args.scale else recheck)(args.out.resolve())
