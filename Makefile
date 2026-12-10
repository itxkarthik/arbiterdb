GO ?= go
STATICCHECK_VERSION ?= v0.8.2
STATICCHECK = $(GO) run honnef.co/go/tools/cmd/staticcheck@$(STATICCHECK_VERSION)

.DEFAULT_GOAL := help

.PHONY: help build test race vet fmt fmt-check lint tidy check linearizability benchmark cluster stop-cluster reset-cluster clean

help: ## Show available targets
	@awk 'BEGIN {FS = ":.*## "} /^[a-zA-Z_-]+:.*## / {printf "  %-14s %s\n", $$1, $$2}' $(MAKEFILE_LIST)

build: ## Build the server and CLI into bin/
	mkdir -p bin
	$(GO) build -o bin/arbiterdb-server ./cmd/server
	$(GO) build -o bin/arbiterdb ./cmd/client

test: ## Run unit, cluster, and integration tests
	$(GO) test ./...

race: ## Run tests with the race detector
	$(GO) test -race ./...

vet: ## Run go vet
	$(GO) vet ./...

fmt: ## Format all Go files in place
	gofmt -w .

fmt-check: ## Fail if any Go file is not gofmt-formatted
	@unformatted=$$(gofmt -l .) || exit 1; \
	if [ -n "$$unformatted" ]; then \
		echo "These files need gofmt (run 'make fmt'):"; \
		echo "$$unformatted"; \
		exit 1; \
	fi

lint: ## Run staticcheck (pinned version)
	$(STATICCHECK) ./...

tidy: ## Tidy go.mod and go.sum
	$(GO) mod tidy

check: fmt-check vet lint race ## Run every pre-commit gate: format, vet, lint, race tests

linearizability: ## Check a real cluster's history with Porcupine under leader kills and pauses (~30s)
	$(GO) test -tags linearizability -run Linearizable -count=1 -v ./integration

benchmark: ## Run reproducible benchmarks
	./scripts/run_benchmarks.sh

cluster: ## Build and start three local nodes
	./scripts/run_cluster.sh

stop-cluster: ## Stop local nodes and keep their data
	./scripts/stop_cluster.sh

reset-cluster: ## Delete local cluster data
	./scripts/reset_cluster.sh

clean: stop-cluster ## Stop nodes and remove binaries, logs, and node data
	rm -rf bin logs data/node1 data/node2 data/node3
