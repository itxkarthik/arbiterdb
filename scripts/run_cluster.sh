#!/usr/bin/env sh
set -eu
mkdir -p bin logs data/node1 data/node2 data/node3
go build -o bin/arbiterdb-server ./cmd/server
for node in node1 node2 node3; do
  ./bin/arbiterdb-server --config config/$node.json > logs/$node.log 2>&1 &
  echo $! > logs/$node.pid
  echo "started $node pid=$(cat logs/$node.pid)"
done
