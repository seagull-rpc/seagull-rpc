"""Recalculate the paired chat and extended WebSocket tables from raw data."""
import csv
import subprocess
import sys
from collections import defaultdict
from pathlib import Path
from statistics import median

root = Path(__file__).resolve().parent


def go_row(file, count):
    lines = file.read_text().splitlines()
    samples = [line.split() for line in lines if line.startswith("Benchmark")]
    if len(samples) != 1 or "PASS" not in lines:
        raise ValueError(file)
    sample = samples[0]
    if sample[:2] != ["BenchmarkChatSendProcesses/clients=500/nodes=8/key=user-8", str(count)]:
        raise ValueError(file)
    row = {key: float(value) for value, key in zip(sample[2::2], sample[3::2], strict=True)}
    for name, expected in {"nodes-used": 8, "inflight-max": 8, "errors": 0,
                           "remote/op": 1, "rpc-hops/op": 4, "deliveries/op": 500,
                           "recipients/op": 499}.items():
        if row[name] != expected:
            raise ValueError(f"{file}: {name} is {row[name]}")
    return row


columns = ["RPC/s", "deliveries/s", "rpc-p95-ns", "delivery-p95-ns",
           "cpu-ns/op", "B/op", "allocs/op", "goroutines"]
writer = csv.writer(sys.stdout, lineterminator="\n")
writer.writerow(["build", "path", "posts_per_run", "runs", *columns])
for build, path in [("previous", root / "previous"), ("current", root)]:
    tool = root.parents[1] / "2026-12-30" / "summarize.py"
    saved = path / "medians.csv"
    check = subprocess.check_output([sys.executable, tool, path / "raw"], text=True)
    if check != saved.read_text():
        raise ValueError(saved)
    for channel in ("ws", "webrtc", "quic", "ws-2500"):
        long = channel == "ws-2500"
        samples = []
        for i in range(1, 7):
            file = (root / channel / f"{i}-{build}-ws.txt" if long
                    else path / "raw" / f"{i}-{channel}.txt")
            samples.append(go_row(file, 2500 if long else 500))
        medians = [round(median(row[k] for row in samples), 4) for k in columns]
        writer.writerow([build, "ws" if long else channel, 2500 if long else 500, len(samples), *medians])

browser = defaultdict(list)
with (root / "chrome.csv").open() as f:
    for row in csv.DictReader(f):
        path = row["browser_path"]
        if (path not in ("ws", "webrtc") or row["node_path"] != "quic"
                or [int(row[k]) for k in ("clients", "warmup", "messages", "deliveries")] != [8, 32, 512, 4096]):
            raise ValueError(row)
        browser[path].append(row)
for path in ("ws", "webrtc"):
    if sorted(int(row["round"]) for row in browser[path]) != [1, 2, 3]:
        raise ValueError(f"incomplete browser samples for {path}")
    values = [median(float(r[k]) for r in browser[path])
              for k in ("rpc_per_s", "rpc_p95_ms", "last_delivery_p95_ms")]
    print("Chrome", path, *values, file=sys.stderr)
