.PHONY: all help deps proto-deps proto build build-race \
        test test-short test-e2e test-verbose cover \
        fmt fmt-check vet staticcheck check \
        run-master run-worker cluster demo load-test clean clean-data

BINARY_DIR     := bin
PROTO_DIR      := api/proto
COVERAGE_FILE  := coverage.out
DATA_DIR       := /tmp/conductor

MASTER  := $(BINARY_DIR)/master
WORKER  := $(BINARY_DIR)/worker
CLIENT  := $(BINARY_DIR)/client

PROTO_FILES := $(wildcard $(PROTO_DIR)/*.proto)

GO       := go
GOBUILD  := $(GO) build
GOTEST   := $(GO) test
GOMOD    := $(GO) mod
GOVET    := $(GO) vet
GOFMT    := $(GO) fmt

BUILD_FLAGS := -trimpath
LDFLAGS     := -s -w

all: deps build test

help: ## Display this help message
	@echo "Conductor Makefile"
	@echo ""
	@echo "Usage: make [target]"
	@echo ""
	@echo "Targets:"
	@grep -E '^[a-z0-9-]+:.*?## .*$$' $(MAKEFILE_LIST) | sort | \
		awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-15s\033[0m %s\n", $$1, $$2}'

deps: ## Download and tidy Go dependencies
	@echo "==> Downloading dependencies..."
	@$(GOMOD) download
	@$(GOMOD) tidy

# The versions are the ones the generated files name.
proto-deps: ## Install protobuf code generators
	@command -v protoc >/dev/null 2>&1 || { echo "Error: protoc not found"; exit 1; }
	@$(GO) install google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.11
	@$(GO) install google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.6.1

proto: proto-deps ## Generate protobuf Go code
	@echo "==> Generating protobuf files..."
	@protoc \
		--go_out=. --go_opt=paths=source_relative \
		--go-grpc_out=. --go-grpc_opt=paths=source_relative \
		$(PROTO_FILES)
	@echo "    Generated: $(PROTO_DIR)/*.pb.go"

build: $(MASTER) $(WORKER) $(CLIENT) ## Build all binaries

# Make cannot see a binary's Go sources, so it would keep a stale binary
# forever. go build always runs; its cache makes an unchanged build fast.
.PHONY: $(MASTER) $(WORKER) $(CLIENT)

$(BINARY_DIR):
	@mkdir -p $@

$(MASTER): $(BINARY_DIR)
	@echo "==> Building master..."
	@$(GOBUILD) $(BUILD_FLAGS) -ldflags "$(LDFLAGS)" -o $@ ./cmd/master

$(WORKER): $(BINARY_DIR)
	@echo "==> Building worker..."
	@$(GOBUILD) $(BUILD_FLAGS) -ldflags "$(LDFLAGS)" -o $@ ./cmd/worker

$(CLIENT): $(BINARY_DIR)
	@echo "==> Building client..."
	@$(GOBUILD) $(BUILD_FLAGS) -ldflags "$(LDFLAGS)" -o $@ ./cmd/client

build-race: ## Build with race detector
	@echo "==> Building with race detector..."
	@mkdir -p $(BINARY_DIR)
	@$(GOBUILD) -race -o $(MASTER) ./cmd/master
	@$(GOBUILD) -race -o $(WORKER) ./cmd/worker
	@$(GOBUILD) -race -o $(CLIENT) ./cmd/client

test: ## Run all tests and print the total coverage
	@echo "==> Running tests..."
	@$(GOTEST) -race -coverprofile=$(COVERAGE_FILE) ./...
	@echo ""
	@$(GO) tool cover -func=$(COVERAGE_FILE) | grep total

test-short: ## Run all tests except the end-to-end ones
	@$(GOTEST) -race -short ./...

test-e2e: ## Run the end-to-end tests
	@$(GOTEST) -race -count=1 ./test

test-verbose: ## Run all tests with verbose output
	@$(GOTEST) -v -race ./...

cover: test ## Write the coverage report to coverage.html
	@$(GO) tool cover -html=$(COVERAGE_FILE) -o coverage.html
	@echo "    Coverage report: coverage.html"

fmt: ## Format Go source files
	@echo "==> Formatting code..."
	@$(GOFMT) ./...

fmt-check: ## Fail if a Go source file is not formatted
	@echo "==> Checking formatting..."
	@out=$$(gofmt -l api cmd internal test) && [ -z "$$out" ] || { echo "Not formatted: $$out"; exit 1; }

vet: ## Run go vet
	@echo "==> Running go vet..."
	@$(GOVET) ./...

# This staticcheck needs a newer Go than go.mod asks for. GOTOOLCHAIN=auto lets
# go download it, which actions/setup-go turns off.
staticcheck: ## Run staticcheck
	@echo "==> Running staticcheck..."
	@GOTOOLCHAIN=auto $(GO) run honnef.co/go/tools/cmd/staticcheck@v0.8.2 ./...

check: fmt-check vet staticcheck ## Check formatting and run go vet and staticcheck

run-master: build ## Run master node (development mode)
	@echo "==> Starting master node..."
	@CONDUCTOR_PROFILE=development $(MASTER)

run-worker: build ## Run worker node (development mode)
	@echo "==> Starting worker node..."
	@CONDUCTOR_PROFILE=development $(WORKER)

cluster: ## Start a local cluster (3 masters + 2 workers) with mTLS and JWT
	@./scripts/start-cluster.sh

demo: ## Kill the leader and a worker while 300 webhooks are sent, and count the lost ones
	@./scripts/demo.sh

load-test: ## Submit webhooks at rising rates and time them (needs k6)
	@./scripts/load-test.sh 50 100 150 200 400

clean: clean-data ## Remove binaries, coverage files and local node data
	@echo "==> Cleaning..."
	@rm -rf $(BINARY_DIR)
	@rm -f $(COVERAGE_FILE) coverage.html

clean-data: ## Remove only local node data (keep binaries)
	@echo "==> Cleaning data..."
	@rm -rf $(DATA_DIR)
