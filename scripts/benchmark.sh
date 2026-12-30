#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."

DURATION="${BENCH_DURATION:-500ms}"
WARMUP="${BENCH_WARMUP:-100ms}"
ROUNDS="${BENCH_ROUNDS:-3}"
OUT="${BENCH_OUT:-docs/benchmark-results.json}"
MARKDOWN="${BENCH_MARKDOWN:-docs/benchmark.md}"

go run ./cmd/benchmark \
  -duration "$DURATION" \
  -warmup "$WARMUP" \
  -rounds "$ROUNDS" \
  -out "$OUT" \
  -markdown "$MARKDOWN"
