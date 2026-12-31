"""Validate and summarize the isolated QUIC comparisons and CPU samples."""
import csv
import json
import os
from pathlib import Path
from statistics import median
import subprocess
import sys

d = Path(sys.argv[1]).resolve()


def read(file):
    with (d / file).open() as f:
        return list(csv.DictReader(f))


def udp(path):
    lines = [r.split()[1:] for r in path.read_text().splitlines() if r.startswith("Udp:")]
    return dict(zip(lines[0],map(int,lines[1]),strict=True))


def save(file,records):
    with (d / file).open("w") as f:
        w = csv.DictWriter(f, list(dict.fromkeys(k for r in records for k in r)),lineterminator="\n")
        w.writeheader()
        w.writerows(records)


rows = read("observations.csv")
cpu = {r["run"]:r for r in read("cpu-groups.csv")}
if len(rows)!=72 or len(cpu)!=24:
    raise ValueError("incomplete input")
for row in rows:
    name = row["run"]
    if row["mode"]!="cpu":
        continue
    profile = cpu[name]
    row.update(profile)
    path = d / name
    a,b = (udp(path/(k+".snmp")) for k in ["before","after"])
    for key in ["OutDatagrams","InErrors","SndbufErrors","RcvbufErrors"]:
        row["udp_"+key]=b[key]-a[key]
    a,b = (json.loads((path/(k+".json")).read_text()) for k in ["before","after"])
    for key in ["gc","gcPause","nvcsw","nivcsw","cpu_ns","mallocs","bytes"]:
        row[key]=b[key]-a[key]
save("profile-runs.csv",[r for r in rows if r["mode"]=="cpu"])
fields = ["mode","rate","host","node"]
metrics = ["RPC/s","cpu-ns/op","rpc-p50-ns","rpc-p95-ns","delivery-p50-ns","delivery-p95-ns","B/op","allocs/op"]
summaries = []
for labels in dict.fromkeys(tuple(r[k] for k in fields) for r in rows):
    selected = [r for r in rows if tuple(r[k] for k in fields)==labels]
    mode,rate,host,node = labels
    expect = 6 if mode=="cpu" else 8
    if sorted(int(r["pair"]) for r in selected)!=list(range(1,1+expect)):
        raise ValueError(labels)
    summary = dict(zip(fields,labels,strict=True))
    summary["runs"] = len(selected)
    for k in selected[0]:
        if k in fields+["run","pair"] or not all(str(r[k]) for r in selected):continue
        summary[k] = median(float(r[k]) for r in selected)
    summaries.append(summary)
    filename = f"{mode}-{rate}-{host}-{node}.stats"
    with (d/filename).open("w") as stream:
        for row in selected:
            print("BenchmarkQUIC-8",500,*(f"{row[k]} {k}" for k in metrics),file=stream)
    print(*labels,*(summary[k] for k in ["RPC/s","cpu-ns/op","delivery-p95-ns"]))
if len(summaries)!=10:
    raise ValueError("incomplete summary")
save("medians.csv",summaries)
with (d/"benchstat.txt").open("w") as log:
    for mode,rate in [("plain",0),("disabled",0),("cpu",0),("cpu",60)]:
        if mode=="plain":
            groups=[("before-before","after-before"),("before-after","after-after"),
                    ("before-before","before-after"),("after-before","after-after")]
        else:
            groups=[("before-before","after-after")]
        for group in groups:
            argv = [os.getenv("BENCHSTAT") or "benchstat", *(f"{mode}-{rate}-{tag}.stats" for tag in group)]
            subprocess.run(argv,cwd=d,stdout=log,check=True)
