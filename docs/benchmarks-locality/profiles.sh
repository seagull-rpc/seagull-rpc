#!/usr/bin/env bash
# Export comparable Go pprof top tables, without absolute machine paths.
set -euo pipefail
cd "$1"
for target in mono chat parallel delivery; do
  for kind in cpu mem mutex block; do
    echo "$target / $kind"
    opts=(-top -nodecount=15)
    if [[ $kind == mem ]]; then opts+=(-alloc_space); fi
    go tool pprof "${opts[@]}" "$target.test" "$target.$kind" |
      sed -E '/^(Time|Build ID):/d;s#(/[^ ]*)*/(seagull-rpc|seagull_example)/#\2/#g'
    echo
  done
done
