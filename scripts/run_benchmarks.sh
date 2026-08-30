#!/usr/bin/env bash

set -euo pipefail

script_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
project_dir=$(dirname -- "$script_dir")
cd "$project_dir"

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
