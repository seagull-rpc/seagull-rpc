"""Validate paired Go benchmark logs and write observations/medians as CSV."""

import csv
import re
import sys
import os
import shutil
import subprocess
from collections import defaultdict
from pathlib import Path
from statistics import median

root = Path(sys.argv[1])
out = Path(sys.argv[2]) if len(sys.argv) > 2 else root / "results"
out.mkdir(exist_ok=True, parents=True)
groups = defaultdict(list)
checks = {"errors": 0, "deliveries/op": 500, "recipients/op": 499,
          "inflight-max": 8, "nodes-used": 8, "remote/op": 1, "rpc-hops/op": 4}
sizes = {"Lifecycle": 10, "AuthCheck": 500, "ChatPlacement": 100, "PlacementBaseline": 100}
profiles = ["ws", "webrtc", "quic"]
sides = ["before", "after"]
observations = []
control = (root / "controls").is_dir()
control_runs = {"Control/" + p: 10 for p in ("webrtc", "quic")}
control_runs.update({"Paced/" + p: 6 for p in profiles})
for side in sides:
    base = root / (side + "-bench")
    transport = {f"transport-{p}-{i}": (p, i) for p in profiles for i in range(1, 7)}
    if control:
        for key, count in control_runs.items():
            group, p = key.split("/")
            rate = 60 if group == "Paced" else 0
            for i in range(1, count + 1):
                transport[f"controls/{p}-{rate}-{i}-{side}"] = (key, i)
    for name in list(sizes) + list(transport):
        f = (root if name.startswith("controls/") else base) / (name + ".txt")
        lines = f.read_text().splitlines()
        if "PASS" not in lines or any("FAIL" in line for line in lines):
            raise ValueError(f)
        rows = [line.split() for line in lines if line.startswith("Benchmark")]
        if not rows or (name in transport and len(rows) != 1):
            raise ValueError(f)
        for bench, n, *stats in rows:
            bench = re.sub(r"-8$", "", bench.removeprefix("Benchmark"))
            data = dict(zip(stats[1::2], map(float, stats[::2]), strict=True))
            if int(n) != sizes.get(name, 500) or data.get("errors", 0):
                raise ValueError((f, bench, n, data))
            if name in transport:
                profile, run = transport[name]
                if bench != "ChatSendProcesses/clients=500/nodes=8/key=user" or any(data[k] != v for k, v in checks.items()):
                    raise ValueError((f, bench, data))
                bench = profile if "/" in profile else "Transport/" + profile
                if data.get("target-RPC/s", 0) != (60 if bench.startswith("Paced/") else 0):
                    raise ValueError((f, bench, data))
            else:
                if not bench.startswith(name + "/"):
                    raise ValueError((f, bench))
                run = len(groups[bench, side]) + 1
            groups[bench, side].append(data)
            observations.append(dict(test=bench, phase=side, run=run, iterations=int(n), **data))


def save(name, records):
    with (out / name).open("w", newline="") as file:
        fields = list(dict.fromkeys(k for row in records for k in row))
        w = csv.DictWriter(file, fieldnames=fields, lineterminator="\n")
        w.writeheader()
        w.writerows(records)


summary = []
for bench in sorted({k for k, phase in groups}):
    a, b = [groups[bench, phase] for phase in sides]
    expected = control_runs.get(bench, 6 if bench.startswith("Transport/") else 5)
    if len(a) != len(b) or len(a) != expected:
        raise ValueError((bench, len(a), len(b)))
    for key in sorted(a[0]):
        low, high = [median(item[key] for item in rows) for rows in (a, b)]
        change = round((high / low - 1) * 100, 2) if low else ""
        summary.append(dict(test=bench, metric=key, before=round(low, 6), after=round(high, 6), delta_percent=change))
        if key in ("hops/op", "remote/op", "local/op") and low != high:
            raise ValueError((bench, key, low, high))
if len(observations) != (592 if control else 516):
    raise ValueError(len(observations))
save("observations.csv", observations)
save("medians.csv", summary)
print(len(observations), "runs,", sum(int(r["iterations"]) * r.get("deliveries/op", 0)
                                    for r in observations if "deliveries/op" in r), "deliveries")


if control:
    # The first six pairs prompted extra runs on two transports. Keep the
    # original and follow-up medians separate above, then pool equal workloads.
    rows = []
    for side in sides:
        with (out / (side + ".stats")).open("w") as log:
            for profile in profiles:
                for mode in ["Stress", "Paced"]:
                    bench = mode + "/" + profile
                    values = groups["Paced/" + profile, side] if mode == "Paced" else (
                        groups["Transport/" + profile, side] + groups["Control/" + profile, side])
                    for stats in values:
                        print(f"Benchmark{bench}-8", 500,
                              " ".join(f"{v} {k}" for k, v in stats.items()), file=log)
                    rows.append(dict(test=bench, phase=side, runs=len(values),
                                     **{k: round(median(r[k] for r in values), 6) for k in values[0]}))
    save("pooled.csv", rows)
    benchstat = os.environ.get("BENCHSTAT") or shutil.which("benchstat")
    if benchstat:
        with (out / "benchstat.txt").open("w") as result:
            subprocess.run([benchstat, "before.stats", "after.stats"], cwd=out,
                           stdout=result, check=True)
