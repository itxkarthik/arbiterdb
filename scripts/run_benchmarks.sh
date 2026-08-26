#!/usr/bin/env bash

set -euo pipefail

BENCHTIME="${BENCHTIME:-1s}"
COUNT="${COUNT:-3}"

exec go test \
  -run='^$' \
  -bench=. \
  -benchmem \
  -benchtime="$BENCHTIME" \
  -count="$COUNT" \
  ./internal/kv \
  ./internal/statemachine \
  ./internal/raft
