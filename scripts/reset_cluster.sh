#!/usr/bin/env sh
set -eu

script_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
project_dir=$(dirname -- "$script_dir")

cd "$project_dir"

if [ -x "$script_dir/stop_cluster.sh" ]; then
  "$script_dir/stop_cluster.sh"
fi

rm -rf data/node1 data/node2 data/node3 logs
mkdir -p data/node1 data/node2 data/node3 logs
