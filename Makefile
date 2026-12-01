SHELL := /bin/bash
GO      ?= go
PKGS    := ./...
VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
LDFLAGS := -s -w -X main.version=$(VERSION)
PROTOC  ?= protoc

# Optional real backends for the integration suites (skipped when unset):
#   PULSE_POSTGRES_DSN=postgres://pulse:pulse@127.0.0.1:5432/pulse?sslmode=disable
#   PULSE_ETCD_ENDPOINTS=http://127.0.0.1:2379

.PHONY: all build test test-race cover vet tidy proto docker chaos chaos-sim chaos-local clean

all: vet build test-race

build: ## Build the scheduler and worker binaries into bin/
	CGO_ENABLED=0 $(GO) build -trimpath -ldflags "$(LDFLAGS)" -o bin/ ./cmd/...

test: ## Unit + integration tests
	$(GO) test -count=1 $(PKGS)

test-race: ## Full suite under the race detector (includes the 1,000-job chaos simulation)
	$(GO) test -race -count=1 -v $(PKGS)

cover: ## Race-enabled tests with coverage
	$(GO) test -race -count=1 -covermode=atomic -coverprofile=coverage.txt $(PKGS)
	$(GO) tool cover -func=coverage.txt | tail -1

vet:
	$(GO) vet $(PKGS)

tidy:
	$(GO) mod tidy

proto: ## Generate gRPC stubs into pkg/api/pb (requires protoc, protoc-gen-go, protoc-gen-go-grpc)
	@command -v $(PROTOC) >/dev/null || { echo "protoc not installed"; exit 1; }
	@command -v protoc-gen-go >/dev/null || { echo "run: go install google.golang.org/protobuf/cmd/protoc-gen-go@latest"; exit 1; }
	@command -v protoc-gen-go-grpc >/dev/null || { echo "run: go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@latest"; exit 1; }
	mkdir -p pkg/api/pb
	$(PROTOC) -I proto --go_out=pkg/api/pb --go_opt=paths=source_relative \
		--go-grpc_out=pkg/api/pb --go-grpc_opt=paths=source_relative proto/scheduler.proto

docker: ## Build the scheduler and worker images
	docker build --target scheduler --build-arg VERSION=$(VERSION) -t pulse-scheduler:$(VERSION) .
	docker build --target worker --build-arg VERSION=$(VERSION) -t pulse-worker:$(VERSION) .

chaos: ## Real Docker chaos run: kill/pause/partition/netem against 2 schedulers + 3 workers + Postgres + etcd
	python3 chaos/run_chaos.py --mode docker --jobs 1000 --report chaos/report-docker.json

chaos-sim: ## In-process chaos simulation only (2 schedulers + 4 workers over loopback HTTP/2)
	$(GO) test -race -count=1 -v -run TestChaosSimulation ./internal/chaos/

chaos-local: build ## Multi-process chaos run against local PostgreSQL + etcd (PULSE_POSTGRES_DSN, PULSE_ETCD_ENDPOINTS)
	python3 chaos/run_chaos.py --mode local --jobs 1000 --report chaos/report-local.json

clean:
	rm -rf bin coverage.txt chaos/report-*.json
