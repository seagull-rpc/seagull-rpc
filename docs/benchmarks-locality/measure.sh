#!/usr/bin/env bash
# Linux. See ../benchmarks-locality.md for the required source snapshots and UI.
# Usage: bash measure.sh G1_WORKSPACE G2_WORKSPACE NEW_OUTPUT_DIR
# Set SMOKE=1 for a functional check only. Never compare smoke timings.
set -euo pipefail
umask 077
if [[ $# != 3 ]]; then
  echo "usage: bash measure.sh G1_WORKSPACE G2_WORKSPACE NEW_OUTPUT_DIR" >&2
  exit 2
fi
here=$(cd "$(dirname "$0")" && pwd -P)
rpc=$(realpath "$here/../..")
app=$(realpath "$rpc/../seagull_example")
old=$(realpath "$1")
prev=$(realpath "$2")
for workspace in "$old" "$prev"; do
  test -f "$workspace/seagull-rpc/go.mod"
  test -f "$workspace/seagull_example/internal/client/placement_baseline_test.go"
done
test -x "$app/bin/seagull-node-chat" && test -f "$app/clients/apps/pwa/embedded/dist/index.html" || { echo 'run make server in seagull_example' >&2; exit 2; }
export BENCHSTAT
BENCHSTAT=$(realpath "$(command -v "${BENCHSTAT:-benchstat}")")
mkdir -- "$3"
dest=$(realpath "$3")
mkdir "$dest"/{logs,raw,profiles}
temp=$(mktemp -d)
trap 'rm -rf -- "$temp"' EXIT
export GOMAXPROCS=8 SEAGULL_BENCH_INFLIGHT=8
unset GOWORK
count=6
rounds=7
samples=500x
maxclients=500
if [[ ${SMOKE:-0} == 1 ]]; then
  count=1
  rounds=1
  samples=10x
  maxclients=10
  export ROUNDS=1 BENCHTIME=5x
  echo 'Smoke run, do not use for comparisons.' | tee "$dest/SMOKE"
else
  export ROUNDS=8 BENCHTIME=950ms
fi
{
  date -u
  go version
  node -v
  ulimit -n
  uname -smr
  lscpu | grep -E 'Model name|^CPU\(s\)|NUMA node\(s\)|Core\(s\) per socket|Socket\(s\)' || true
  head -1 /proc/meminfo
  findmnt -no FSTYPE -T "$temp"
} > "$dest/environment.txt"

# Generate a separate client package compiled without profiles. Keep the
# working tree and the two historical snapshots untouched.
mkdir "$temp/seagull_example"
for lib in seagull-rpc seagull-rpc-ts; do ln -s "$app/../$lib" "$temp/$lib"; done
(
  cd "$app"
  inputs=(go.mod go.sum internal contracts cmd seagull test)
  for file in go.work go.work.sum; do
    if [[ -f "$file" ]]; then inputs+=("$file"); fi
  done
  tar -cf - --exclude=node_modules --exclude=.seagull --exclude=dist "${inputs[@]}" |
    tar -C "$temp/seagull_example" -xf -
  cd "$temp/seagull_example"
  mv internal/service/nodes.go internal/service/nodes.go.off
  go tool seagull build
  test -f bin/seagull-server && test ! -e bin/seagull-node-chat
) > "$dest/logs/mono-build" 2>&1

run() {
  local label=$1 cwd=$2 pkg=$3 re=$4 n=$5 time=$6
  shift 6
  if [[ ${SMOKE:-0} == 1 ]]; then n=1; time=5x; fi
  echo "$(date -u +%FT%TZ) $label"
  local file="$dest/logs/$label.txt"
  (cd "$cwd"; go test -run '^$' -bench "$re" -count="$n" -benchtime="$time" -benchmem -timeout=50m "$@" "$pkg") > "$file" 2>&1 ||
    { tail -12 "$file" >&2; return 1; }
  grep -q '^Benchmark' "$file" || { echo "missing benchmark: $label" >&2; return 1; }
  grep -E '^(goos:|goarch:|pkg:|cpu:|Benchmark)' "$file" > "$dest/raw/$label.txt"
}
bash "$app/test/bench-matched.sh" "$old/seagull-rpc" "$prev/seagull-rpc" "$dest/matched"
for gen in 1 2 3; do
  grep -E '^(goos:|goarch:|pkg:|cpu:|Benchmark)' "$dest/matched/g$gen.txt" > "$dest/raw/matched-g$gen.txt"
done
legacy=./internal/client
client=./test/integration
cluster=./cluster
run baseline-g1 "$old/seagull_example" "$legacy" '^BenchmarkPlacementBaseline$' 8 700ms
run baseline-g2 "$prev/seagull_example" "$legacy" '^BenchmarkPlacementBaseline$' 8 700ms
run baseline-g3 "$app" "$client" '^BenchmarkPlacementBaseline$' 8 700ms
node "$app/test/bench-deployment.mjs" "$rounds" > "$dest/deployment.csv"
run life "$app" "$client" '^BenchmarkLifecycle$' "$count" 8x
run actual-mono "$temp/seagull_example" "$client" '^BenchmarkChatPlacement$/^mono$' "$count" 950ms
run chat "$app" "$client" '^Benchmark(ChatPlacement|Tracing)$' "$count" 950ms
run tree "$rpc" "$cluster" '^BenchmarkLocalTree$' "$count" 350ms
SEAGULL_BENCH_MAX_CLIENTS=$maxclients SEAGULL_BENCH_MAX_NODES=8 \
  run chat-parallel "$app" "$client" '^BenchmarkChatSendParallel$' "$count" "$samples"
SEAGULL_BENCH_MAX_CLIENTS=$maxclients SEAGULL_BENCH_MAX_NODES=8 SEAGULL_BENCH_NODE_BIN="$app/bin/seagull-node-chat" \
  run chat-processes "$app" "$client" '^BenchmarkChatSendProcesses$' "$count" "$samples"
# Repeat with a slot per session. At 500 clients and 500 sends this
# schedules a single burst with one request from each participant.
SEAGULL_BENCH_MAX_CLIENTS=$maxclients SEAGULL_BENCH_MAX_NODES=8 SEAGULL_BENCH_INFLIGHT=500 SEAGULL_BENCH_NODE_BIN="$app/bin/seagull-node-chat" \
  run chat-burst "$app" "$client" '^BenchmarkChatSendProcesses$' "$count" "$samples"
run queue "$rpc" ./rpc '^BenchmarkBroadcastQueue$' 8 350ms
CRYPT_RPC_BENCH_SIZES=4096 CRYPT_RPC_BENCH_WARM_MS=10 \
  run stages "$rpc" ./internal/diagnostics '^BenchmarkClientStages$/^records$/4KiB/^(MessagePackEncode|MessagePackDecode|WireEncode|WireDecode|CodecRoundtrip)$' "$count" 300ms
run micro "$rpc" "$cluster" '^BenchmarkPlacement$' 8 350ms
run posting "$app" ./internal/modules/users '^BenchmarkPostingAllowed$' 8 350ms
run core "$rpc" "$cluster" '^Benchmark(NestedCalls|Workload)$' "$count" 800ms
GOMAXPROCS=2 SEAGULL_BENCH_PROCESSES=1 \
  run process "$rpc" "$cluster" '^BenchmarkComputeProcesses$' 7 1500ms
SEAGULL_BENCH_MAX_CLIENTS=$maxclients SEAGULL_BENCH_MAX_NODES=8 \
  run parallel "$rpc" "$cluster" '^BenchmarkWorkloadParallel$' 7 2s
run chat-g2 "$prev/seagull_example" "$legacy" '^Benchmark(ChatPlacement|Tracing|AuthCheck)$' "$count" 950ms
run auth "$app" "$client" '^Benchmark(PolicyCall|AuthCheck)$' 8 350ms
run local-access "$app" ./internal/service '^BenchmarkLocalAuthorization$' 8 350ms

# Optional second filesystem. Go and bench-matched each create their own
# temporary subdirectories. Never remove or alter the supplied directory.
if [[ -n ${DISK_TMPDIR:-} && ${SMOKE:-0} != 1 ]]; then
  disk=$(realpath "$DISK_TMPDIR")
  test -d "$disk" && test -w "$disk"
  findmnt -no FSTYPE -T "$disk" >> "$dest/environment.txt"
  TMPDIR="$disk" bash "$app/test/bench-matched.sh" "$old/seagull-rpc" "$prev/seagull-rpc" "$dest/disk-matched"
  for gen in 1 2 3; do
    grep -E '^(goos:|goarch:|pkg:|cpu:|Benchmark)' "$dest/disk-matched/g$gen.txt" > "$dest/raw/disk-g$gen.txt"
  done
  TMPDIR="$disk" SEAGULL_BENCH_MAX_CLIENTS=100 SEAGULL_BENCH_MAX_NODES=8 SEAGULL_BENCH_NODE_BIN="$app/bin/seagull-node-chat" \
    run chat-disk "$app" "$client" '^BenchmarkChatSendProcesses$/^clients=(10|100)$/^nodes=(0|1|8)$/^key=(room|user)$' "$count" "$samples"
fi

for mode in mono chat parallel delivery; do
  prefix="$dest/profiles/$mode"
  flags=(-o "$prefix.test" -cpuprofile="$prefix.cpu" -memprofile="$prefix.mem" -mutexprofile="$prefix.mutex" -blockprofile="$prefix.block")
  if [[ $mode == delivery ]]; then
    SEAGULL_BENCH_MAX_CLIENTS=100 SEAGULL_BENCH_MAX_NODES=8 \
      run profile-delivery "$app" "$client" '^BenchmarkChatSendParallel$/^clients=100$/^nodes=8$/^key=user$' 1 3000x "${flags[@]}"
  elif [[ $mode == parallel ]]; then
    SEAGULL_BENCH_MAX_CLIENTS=100 SEAGULL_BENCH_MAX_NODES=8 \
      run profile-parallel "$rpc" "$cluster" '^BenchmarkWorkloadParallel$/^nodes=8$/^clients=100$' 1 6s "${flags[@]}"
  else
    run "profile-$mode" "$app" "$client" '^BenchmarkChatPlacement$/^'"$mode"'$/^Send128$' 1 5s "${flags[@]}"
  fi
done
bash "$here/profiles.sh" "$dest/profiles" > "$dest/profiles.txt"
if [[ ${SMOKE:-0} == 1 ]]; then
  node "$here/summarize.mjs" "$dest"
else
  node "$here/summarize.mjs" "$dest" --check
fi
echo "Output in $dest"
