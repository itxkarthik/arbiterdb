#!/usr/bin/env sh
set -eu

script_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
project_dir=$(dirname -- "$script_dir")
cd "$project_dir"

mkdir -p bin logs data/node1 data/node2 data/node3
go build -o bin/arbiterdb-server ./cmd/server
go build -o bin/arbiterdb ./cmd/client
for node in node1 node2 node3; do
  ./bin/arbiterdb-server --config config/$node.json > logs/$node.log 2>&1 &
  echo $! > logs/$node.pid
  echo "started $node pid=$(cat logs/$node.pid)"
done
