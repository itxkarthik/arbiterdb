GO ?= go
STATICCHECK_VERSION ?= v0.8.2
STATICCHECK = $(GO) run honnef.co/go/tools/cmd/staticcheck@$(STATICCHECK_VERSION)
VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
LDFLAGS = -X main.version=$(VERSION)
RELEASE_PLATFORMS = linux/amd64 linux/arm64 darwin/amd64 darwin/arm64

.DEFAULT_GOAL := help

.PHONY: help build release test race vet fmt fmt-check lint tidy check linearizability benchmark cluster stop-cluster reset-cluster clean

help: ## Show available targets
	@awk 'BEGIN {FS = ":.*## "} /^[a-zA-Z_-]+:.*## / {printf "  %-14s %s\n", $$1, $$2}' $(MAKEFILE_LIST)

build: ## Build the server and CLI into bin/
	mkdir -p bin
	$(GO) build -trimpath -ldflags "$(LDFLAGS)" -o bin/arbiterdb-server ./cmd/server
	$(GO) build -trimpath -ldflags "$(LDFLAGS)" -o bin/arbiterdb ./cmd/client

release: ## Cross-build release binaries and SHA256SUMS into dist/ (start from an empty dist/)
	mkdir -p dist
	for platform in $(RELEASE_PLATFORMS); do \
		os=$${platform%/*}; arch=$${platform#*/}; \
		CGO_ENABLED=0 GOOS=$$os GOARCH=$$arch $(GO) build -trimpath -ldflags "$(LDFLAGS)" -o dist/arbiterdb-server-$(VERSION)-$$os-$$arch ./cmd/server || exit 1; \
		CGO_ENABLED=0 GOOS=$$os GOARCH=$$arch $(GO) build -trimpath -ldflags "$(LDFLAGS)" -o dist/arbiterdb-$(VERSION)-$$os-$$arch ./cmd/client || exit 1; \
	done
	cd dist && sha256sum arbiterdb*-$(VERSION)-* > SHA256SUMS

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
