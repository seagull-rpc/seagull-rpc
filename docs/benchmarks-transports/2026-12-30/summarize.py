"""Validate Go benchmark rows and report medians across six transport orders."""
import csv
import sys
from pathlib import Path
from statistics import median

data = Path(__file__).resolve().parent / "raw" if len(sys.argv) == 1 else Path(sys.argv[1])
columns = ["RPC/s", "deliveries/s", "rpc-p95-ns", "delivery-p95-ns", "recipient-p95-ns",
           "cpu-ns/op", "B/op", "allocs/op"]
checks = {"inflight-max": 8, "nodes-used": 8, "remote/op": 1, "rpc-hops/op": 4,
          "deliveries/op": 500, "recipients/op": 499, "errors": 0}
out = csv.writer(sys.stdout, lineterminator="\n")
out.writerow(["channel", "runs", "min-RPC/s", "max-RPC/s", *columns])
for channel in ("ws", "webrtc", "quic"):
    samples = []
    for i in range(1, 7):
        path = data / f"{i}-{channel}.txt"
        lines = path.read_text().splitlines()
        rows = [s.split() for s in lines if s.startswith("BenchmarkChatSendProcesses/")]
        if "PASS" not in lines or len(rows) != 1 or rows[0][:2] != [
                "BenchmarkChatSendProcesses/clients=500/nodes=8/key=user-8", "500"]:
            raise ValueError(path)
        row = rows[0]
        metrics = {name: float(value) for value, name in zip(row[2::2], row[3::2], strict=True)}
        for name, expected in checks.items():
            if metrics[name] != expected:
                raise ValueError(f"{path}: {name} = {metrics[name]}")
        samples.append(metrics)
    rates = [s["RPC/s"] for s in samples]
    values = [median(s[name] for s in samples) for name in columns]
    out.writerow([channel, len(samples), min(rates), max(rates), *[round(v, 4) for v in values]])
