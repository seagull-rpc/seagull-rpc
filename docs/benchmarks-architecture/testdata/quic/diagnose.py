"""Run on Linux after measure.sh. All input trees and binaries must be trusted.

python3 diagnose.py PREVIOUS_EXAMPLE CURRENT_EXAMPLE MEASURE_OUTPUT NEW_OUTPUT
All deployments use the same chat/3 application and storage schema.
"""
import csv
import json
from itertools import product
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys

here = Path(__file__).resolve().parent
phases = ("before", "after")
before, after, source, out = (Path(arg).resolve() for arg in sys.argv[1:])
out.mkdir()
ENV = dict(os.environ, GOMAXPROCS="8", GOFLAGS="-buildvcs=false", GOWORK="off",
           SEAGULL_BENCH_MAX_CLIENTS="500", SEAGULL_BENCH_MAX_NODES="8",
           SEAGULL_BENCH_INFLIGHT="8", SEAGULL_BENCH_TRANSPORT="quic",
           SEAGULL_BENCH_NODE_TRANSPORT="quic")
benchmark = "BenchmarkChatSendProcesses/clients=500/nodes=8/key=user"


def instrument(phase, root, pkg):
    child = out / phase
    child.mkdir()
    original = root / pkg / "chat_parallel_benchmark_test.go"
    text = original.read_text()
    module = re.search(r"(?m)^package (\w+)", text)[1]
    for token, insert in [("b.ResetTimer()", "endProfile := observeChat(b)\n\tb.ResetTimer()"),
                          ("b.StopTimer()", "b.StopTimer()\n\tendProfile()")]:
        if text.count(token) != 1:
            raise ValueError(original)
        text = text.replace(token, insert)
    modified = child / original.name
    modified.write_text(text)
    window = child / "window.go"
    window.write_text((here / "window.go").read_text().replace("package client\n", f"package {module}\n"))
    overlay = child / "overlay.json"
    overlay.write_text(json.dumps({"Replace": {
        str(original): str(modified), str(original.with_name("profile_window_test.go")): str(window)
    }}))
    subprocess.run(["go", "test", "-c", "-overlay", str(overlay),
                    "-o", str(child / "instrumented.test"), "./" + pkg],
                   cwd=root, env=ENV, check=True)


def run(mode, host, node, index, rate):
    key = f"{mode}-{rate}-{index}-{host}-{node}"
    print(key, flush=True)
    path = out / key
    path.mkdir()
    executable = (source / (host + "-bench") / "app.test" if mode == "plain"
                  else out / host / "instrumented.test")
    worker = source / (node + "-bench") / "chat"
    env = dict(ENV, SEAGULL_BENCH_NODE_BIN=str(worker), SEAGULL_BENCH_RATE=str(rate),
               CHAT_OBSERVE=str(path) if mode == "cpu" else "",
               CHAT_PROFILE="cpu" if mode == "cpu" else "")
    cmd = ["unshare", "--user", "--map-root-user", "--net", "bash", "-ec",
           'ip link set lo up; exec "$@"', "bench", str(executable), "-test.run=^$",
           "-test.bench=^"+benchmark.replace("/", "$/^")+"$", "-test.benchmem",
           "-test.benchtime=500x", "-test.timeout=3m"]
    f = path / "result.txt"
    with f.open("x") as stream:
        subprocess.run(cmd, stdout=stream, stderr=subprocess.STDOUT, env=env, check=True)
    lines = f.read_text().splitlines()
    records = [line for line in lines if line.startswith("Benchmark")]
    if len(records)!=1 or "PASS" not in lines or any("FAIL" in s for s in lines):
        raise ValueError(key)
    name, n, *values = records[0].split()
    if name != benchmark+"-8" or n!="500":
        raise ValueError((key,records[0]))
    data = dict(zip(values[1::2], map(float,values[::2]),strict=True))
    expected = {"errors":0, "nodes-used":8, "rpc-hops/op":4, "remote/op":1,
                "deliveries/op":500, "recipients/op":499, "inflight-max":8}
    if any(data[k]!=v for k,v in expected.items()) or data.get("target-RPC/s",0)!=rate:
        raise ValueError((key, data))
    if mode == "cpu" and not (path / "active.cpu.pb.gz").is_file():
        raise ValueError(key)
    return dict(run=key, host=host, node=node, mode=mode, rate=rate, pair=index, **data)


def save(rows):
    with (out/"observations.csv").open("w") as stream:
        table = csv.DictWriter(stream, list(dict.fromkeys(k for row in rows for k in row)), lineterminator="\n")
        table.writeheader()
        table.writerows(rows)


instrument("before", before, "internal/client")
instrument("after", after, "test/integration")
rows = []
# Each combination occupies each slot twice. Separate raw, disabled probes
# and real profiles. The last two change the test executable's code layout.
combinations = list(product(phases, phases))
for i in range(8):
    order = combinations[i%4:] + combinations[:i%4]
    if i >= 4:
        order.reverse()
    for host, node in order:
        rows.append(run("plain",host,node,i+1,0))
    for host in (phases if i%2==0 else reversed(phases)):
        rows.append(run("disabled",host,host,i+1,0))
    save(rows)
for i in range(6):
    for rate in ((0,60) if i%2==0 else (60,0)):
        for host in (phases if (i + rate//60)%2==0 else reversed(phases)):
            rows.append(run("cpu",host,host,i+1,rate))
    save(rows)
if len(rows)!=72:
    raise ValueError(len(rows))
print("profile and cross-checks complete", flush=True)
subprocess.run([sys.executable, str(here/"analyze.py")], cwd=out, check=True)
