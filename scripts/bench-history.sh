#!/usr/bin/env bash
# One fixed replay, optionally recording a CPU profile to HISTORY_CPU.
set -euo pipefail
cd "$(dirname "$0")/.."
tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT
export GOMAXPROCS=8
go test -c -o "$tmp/history.test" ./internal/order
"$tmp/history.test" -test.run '^$' -test.bench '^BenchmarkOrderHistory$' -test.benchtime=1x
