#!/usr/bin/env bash
# Linux. Each checkout needs its own replace entries and generated files.
# Usage: bash measure.sh BEFORE_EXAMPLE AFTER_EXAMPLE NEW_OUTPUT_DIR
set -euo pipefail
umask 077
[[ $# == 3 ]] || { echo "usage: $0 BEFORE_EXAMPLE AFTER_EXAMPLE NEW_OUTPUT_DIR" >&2; exit 2; }
before=$(realpath "$1")
after=$(realpath "$2")
here=$(cd "$(dirname "$0")" && pwd -P)
mkdir -- "$3"
out=$(realpath "$3")
export GOMAXPROCS=8 SEAGULL_BENCH_MAX_CLIENTS=500 SEAGULL_BENCH_MAX_NODES=8
export SEAGULL_BENCH_INFLIGHT=8 SEAGULL_BENCH_RATE=0
export SEAGULL_BENCH_TRANSPORT=ws SEAGULL_BENCH_NODE_TRANSPORT=ws
loopback=(unshare --user --map-root-user --net bash -ec 'ip link set lo up; exec "$@"' bench)
for side in before after; do
    dir="$out/$side-bench"
    mkdir "$dir"
    cd "${!side}"
    pkg=./test/integration
    if [[ ! -d "$pkg" ]]; then pkg=./internal/client; fi
    go test -c -o "$dir/app.test" "$pkg"
    go build -o "$dir/chat" ./cmd/nodes/chat
    export SEAGULL_BENCH_NODE_BIN="$dir/chat"
    for kind in Lifecycle:10 ChatPlacement:100 AuthCheck:500 PlacementBaseline:100; do
        b=${kind%:*}
        log="$dir/$b.txt"
        "${loopback[@]}" "$dir/app.test" -test.run='^$' -test.bench="^Benchmark${b}$" \
            -test.benchmem -test.benchtime="${kind#*:}x" -test.count=5 -test.timeout=10m >"$log" 2>&1 ||
            { tail -8 "$log"; exit 1; }
        grep -qx PASS "$log"
    done
done

pair() {
    local kind=$1 profile=$2 rate=$3 i=$4 dir side log
    local sides=(before after)
    if (( (i+rate/60)%2 == 0 )); then sides=(after before); fi
    export SEAGULL_BENCH_TRANSPORT=$profile SEAGULL_BENCH_NODE_TRANSPORT=$profile SEAGULL_BENCH_RATE=$rate
    for side in "${sides[@]}"; do
        dir="$out/$side-bench"
        export SEAGULL_BENCH_NODE_BIN="$dir/chat"
        log="$dir/transport-$profile-$i.txt"
        if [[ "$kind" == control ]]; then log="$out/controls/$profile-$rate-$i-$side.txt"; fi
        echo "$(date -u +%T) $kind $profile $rate $i $side"
        "${loopback[@]}" "$dir/app.test" -test.run='^$' \
            -test.bench='^BenchmarkChatSendProcesses$/^clients=500$/^nodes=8$/^key=user$' \
            -test.benchmem -test.benchtime=500x -test.timeout=3m >"$log" 2>&1 ||
            { tail -8 "$log"; exit 1; }
        grep -qx PASS "$log"
    done
}
for i in {1..6}; do
    channels=(ws quic webrtc)
    for k in 0 1 2; do pair main "${channels[$(((i+k-1)%3))]}" 0 "$i"; done
done
mkdir "$out/controls"
for i in {1..10}; do
    modes=(0 60)
    for j in 0 1; do
        rate=${modes[$(((i+j)%2))]}
        if ((rate==60 && i>6)); then continue; fi
        channels=(ws quic webrtc)
        if ((rate==0)); then channels=(webrtc quic); fi
        for k in "${!channels[@]}"; do
            pair control "${channels[$(((i+k-1)%${#channels[@]}))]}" "$rate" "$i"
        done
    done
done
python3 "$here/summarize.py" "$out" "$out/results"
