.PHONY: build test race vet check benchmark cluster stop-cluster reset-cluster clean

build:
	mkdir -p bin
	go build -o bin/arbiterdb-server ./cmd/server
	go build -o bin/arbiterdb ./cmd/client

test:
	go test ./...

race:
	go test -race ./...

vet:
	go vet ./...

check: vet test

benchmark:
	./scripts/run_benchmarks.sh

cluster:
	./scripts/run_cluster.sh

stop-cluster:
	./scripts/stop_cluster.sh

reset-cluster:
	./scripts/reset_cluster.sh

clean: stop-cluster
	rm -rf bin logs data/node1 data/node2 data/node3
