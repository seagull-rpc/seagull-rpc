#!/usr/bin/env bash
# Confirm the timed disk sample with an equal amount of work in every group.
set -euo pipefail
umask 077
if [[ $# != 3 || -z ${DISK_TMPDIR:-} ]]; then
  echo "usage: DISK_TMPDIR=... bash repeat-disk.sh G1_WORKSPACE G2_WORKSPACE NEW_OUTPUT_DIR" >&2
  exit 2
fi
here=$(cd "$(dirname "$0")" && pwd -P)
app=$(realpath "$here/../../../seagull_example")
disk=$(realpath "$DISK_TMPDIR")
test -d "$disk" && test -w "$disk"
export BENCHSTAT
BENCHSTAT=$(realpath "$(command -v "${BENCHSTAT:-benchstat}")")
mkdir -- "$3"
dest=$(realpath "$3")
mkdir "$dest/raw"
{
  date -u
  go version
  node -v
  uname -smr
  findmnt -no FSTYPE -T "$disk"
  echo 'GOMAXPROCS=8 ROUNDS=24 BENCHTIME=500x'
} > "$dest/environment.txt"
GOMAXPROCS=8 TMPDIR="$disk" ROUNDS=24 BENCHTIME=500x \
  bash "$app/test/bench-matched.sh" "$1/seagull-rpc" "$2/seagull-rpc" "$dest/measurements"
for gen in 1 2 3; do
  grep -E '^(goos:|goarch:|pkg:|cpu:|Benchmark)' "$dest/measurements/g$gen.txt" > "$dest/raw/disk-g$gen.txt"
done
node "$here/summarize.mjs" "$dest"
node "$here/paired.mjs" "$dest" fixed
