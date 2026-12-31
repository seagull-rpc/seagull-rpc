#!/usr/bin/env bash
# Run from any working directory. Pass the directory created by bench-transports.sh.
set -euo pipefail
if [[ $# -gt 0 ]]; then set -- "$(realpath "$1")"; fi
cd "$(dirname "$0")"
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
dir=${1:-"$PWD/raw"}
node summarize.mjs "$dir" > "$tmp/medians.csv"
for p in ws webrtc quic; do
    grep -E '^(goos:|goarch:|pkg:|cpu:|BenchmarkChatSendProcesses/clients=500/nodes=8/key=user-8[[:space:]])' \
        "$dir/processes-$p.txt" > "$tmp/$p.txt"
    grep '^Benchmark' "$dir/repeat-$p.txt" >> "$tmp/$p.txt"
done
benchstat -filter '.unit:(ns/op OR RPC/s OR deliveries/s OR rpc-p95-ns OR delivery-p95-ns OR B/op OR allocs/op)' \
    ws="$tmp/ws.txt" webrtc="$tmp/webrtc.txt" quic="$tmp/quic.txt" > "$tmp/peak.txt"
benchstat -filter '.unit:(ns/op OR RPC/s OR p95-ns OR B/op OR allocs/op)' \
    ws="$dir/placement-ws.txt" webrtc="$dir/placement-webrtc.txt" quic="$dir/placement-quic.txt" > "$tmp/placement.txt"
cat "$tmp/peak.txt" "$tmp/placement.txt" > "$tmp/benchstat.txt"
cp "$tmp/medians.csv" "$tmp/benchstat.txt" .
