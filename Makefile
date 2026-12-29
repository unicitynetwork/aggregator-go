.PHONY: build test test-race test-docker test-docker-race test-docker-rocksdb test-docker-e2e test-docker-all clean run lint fmt vet performance-test

# Build variables
BINARY_NAME=aggregator
BUILD_DIR=bin
MAIN_PATH=./cmd/aggregator
GO_BUILD_TAGS ?=
GO_BUILD_FLAGS :=
ifneq ($(strip $(GO_BUILD_TAGS)),)
GO_BUILD_FLAGS += -tags $(GO_BUILD_TAGS)
endif

# Build the application
build:
	@echo "Building $(BINARY_NAME)..."
	@mkdir -p $(BUILD_DIR)
	@go build $(GO_BUILD_FLAGS) -o $(BUILD_DIR)/$(BINARY_NAME) $(MAIN_PATH)

# Run the application
run: build
	@echo "Running $(BINARY_NAME)..."
	@./$(BUILD_DIR)/$(BINARY_NAME)

# Run tests
test:
	@echo "Running tests..."
	@go test $(GO_BUILD_FLAGS) -v ./...

# Run tests with race detection
test-race:
	@echo "Running tests with race detection..."
	@go test $(GO_BUILD_FLAGS) -race -v ./...

# Run tests in the test runner container (scripts/test-in-docker.sh): the host
# needs only Docker. TEST_ARGS replaces the go test arguments of test-docker and
# test-docker-race, for example TEST_ARGS='-v -run TestX ./internal/round/'.
TEST_ARGS ?= ./...

test-docker:
	@scripts/test-in-docker.sh go test $(TEST_ARGS)

test-docker-race:
	@scripts/test-in-docker.sh go test -race $(TEST_ARGS)

# The rocksdb-gated tests, selected as the CI test-rocksdb job selects them
test-docker-rocksdb:
	@scripts/test-in-docker.sh scripts/test-rocksdb-gated.sh

# The e2e_bft end-to-end tests. TestBFTIntegratedMeasurement, also behind
# e2e_bft, is a long measurement and runs only when asked for:
#   scripts/test-in-docker.sh go test -tags e2e_bft -run TestBFTIntegratedMeasurement -timeout 70m ./test/integration/
test-docker-e2e:
	@scripts/test-in-docker.sh go test -tags e2e_bft -run '^(TestBFTShardingE2E|TestBFTConsolidationE2E|TestBFTParentE2E)$$' -timeout 30m ./test/integration/

# The default suite, the rocksdb-gated tests and the e2e_bft tests
test-docker-all: test-docker test-docker-rocksdb test-docker-e2e

# Run benchmarks
benchmark:
	@echo "Running benchmarks..."
	@go test $(GO_BUILD_FLAGS) -bench=. -benchmem ./...

# Build and run performance test
performance-test:
	@echo "Building performance test..."
	@mkdir -p $(BUILD_DIR)
	@go build -o $(BUILD_DIR)/performance-test ./cmd/performance-test
	@echo "Starting performance test (make sure aggregator is running on localhost:3000)..."
	@./$(BUILD_DIR)/performance-test

# Run performance test with custom URL and auth header
performance-test-auth:
	@echo "Building performance test..."
	@mkdir -p $(BUILD_DIR)
	@go build -o $(BUILD_DIR)/performance-test ./cmd/performance-test
	@if [ -z "$(URL)" ]; then \
		echo "Error: URL parameter required. Usage: make performance-test-auth URL=http://localhost:8080 AUTH='Bearer token'"; \
		exit 1; \
	fi
	@echo "Starting performance test against $(URL)..."
	@AGGREGATOR_URL="$(URL)" AUTH_HEADER="$(AUTH)" ./$(BUILD_DIR)/performance-test

# Format code
fmt:
	@echo "Formatting code..."
	@go fmt ./...

# Vet code
vet:
	@echo "Vetting code..."
	@go vet ./...

# Lint code (requires golangci-lint)
lint:
	@echo "Linting code..."
	@golangci-lint run

# Clean build artifacts
clean:
	@echo "Cleaning..."
	@rm -rf $(BUILD_DIR)
	@go clean

# Install dependencies
deps:
	@echo "Installing dependencies..."
	@go mod download
	@go mod tidy

docker-run-clean:
	@echo "Rebuilding services with clean state as current user..."
	@docker compose down
	@rm -rf ./data
	@mkdir -p ./data/genesis/root ./data/genesis-root ./data/mongodb_data ./data/redis_data ./data/smt-rocksdb && chmod -R 777 ./data
	@USER_UID=$$(id -u) USER_GID=$$(id -g) LOG_LEVEL=debug docker compose up --force-recreate -d --build
	@echo "Services rebuilt with user UID=$$(id -u):$$(id -g)"

docker-run-clean-keep-tb:
	@echo "Rebuilding services with clean state but preserving BFT config as current user..."
	@docker compose down
	@rm -rf ./data/mongodb_data ./data/redis_data ./data/smt-rocksdb
	@mkdir -p ./data/genesis/root ./data/genesis-root ./data/mongodb_data ./data/redis_data ./data/smt-rocksdb && chmod -R 777 ./data
	@USER_UID=$$(id -u) USER_GID=$$(id -g) LOG_LEVEL=debug docker compose up --force-recreate -d --build
	@echo "Services rebuilt with user UID=$$(id -u):$$(id -g)"

docker-restart-aggregator:
	@echo "Rebuilding and restarting aggregator service..."
	@docker compose stop aggregator
	@docker compose build aggregator
	@USER_UID=$$(id -u) USER_GID=$$(id -g) LOG_LEVEL=debug docker compose up -d --force-recreate --no-deps aggregator
	@echo "Aggregator service restarted"

docker-run-ha-clean:
	@echo "Rebuilding services with clean state and HA enabled as current user..."
	@docker compose -f ha-compose.yml down
	@rm -rf ./data
	@mkdir -p ./data/genesis/root ./data/genesis-root ./data/mongodb_data/mongo1 ./data/mongodb_data/mongo2 ./data/mongodb_data/mongo3 ./data/redis_data && chmod -R 777 ./data
	@USER_UID=$$(id -u) USER_GID=$$(id -g) LOG_LEVEL=debug docker compose -f ha-compose.yml up --force-recreate -d --build
	@echo "Services rebuilt with user UID=$$(id -u):$$(id -g)"

docker-run-ha-clean-keep-tb:
	@echo "Rebuilding services with clean state but preserving BFT config and HA enabled as current user..."
	@docker compose -f ha-compose.yml down
	@rm -rf ./data/mongodb_data ./data/redis_data
	@mkdir -p ./data/genesis/root ./data/genesis-root ./data/mongodb_data/mongo1 ./data/mongodb_data/mongo2 ./data/mongodb_data/mongo3 ./data/redis_data && chmod -R 777 ./data
	@USER_UID=$$(id -u) USER_GID=$$(id -g) LOG_LEVEL=debug docker compose -f ha-compose.yml up --force-recreate -d --build
	@echo "Services rebuilt with user UID=$$(id -u):$$(id -g)"

docker-restart-ha:
	@echo "Rebuilding and restarting HA aggregator services..."
	@docker compose -f ha-compose.yml stop aggregator-1 aggregator-2
	@docker compose -f ha-compose.yml build aggregator-1 aggregator-2
	@USER_UID=$$(id -u) USER_GID=$$(id -g) LOG_LEVEL=debug docker compose -f ha-compose.yml up -d --force-recreate --no-deps aggregator-1 aggregator-2
	@echo "HA Aggregator services restarted"


docker-run-sh-clean-keep-tb:
	@echo "Rebuilding services with clean state but preserving BFT config, with sharding enabled as current user..."
	@docker compose -f sharding-compose.yml down
	@rm -rf ./data/mongodb_shard1_data ./data/mongodb_shard2_data ./data/mongodb_root_data ./data/redis_shared_data
	@mkdir -p ./data/genesis/root ./data/genesis-root ./data/mongodb_shard1_data ./data/mongodb_shard2_data ./data/mongodb_root_data ./data/redis_shared_data && chmod -R 777 ./data
	@mkdir -p ./logs/shard1 ./logs/shard2 ./logs/root && chmod -R 777 ./logs
	@USER_UID=$$(id -u) USER_GID=$$(id -g) LOG_LEVEL=debug docker compose -f sharding-compose.yml up --force-recreate -d --build
	@echo "Services rebuilt with user UID=$$(id -u):$$(id -g)"

docker-run-sh-monitoring-clean-keep-tb:
	@echo "Rebuilding sharded services with monitoring enabled as current user..."
	@docker compose -f sharding-compose.yml -f docker-compose.monitoring.yml down
	@rm -rf ./data/mongodb_shard1_data ./data/mongodb_shard2_data ./data/mongodb_root_data ./data/redis_shared_data
	@mkdir -p ./data/genesis/root ./data/genesis-root ./data/mongodb_shard1_data ./data/mongodb_shard2_data ./data/mongodb_root_data ./data/redis_shared_data && chmod -R 777 ./data
	@mkdir -p ./logs/shard1 ./logs/shard2 ./logs/root && chmod -R 777 ./logs
	@USER_UID=$$(id -u) USER_GID=$$(id -g) LOG_LEVEL=debug PROMETHEUS_TARGETS_FILE=sharded.json docker compose -f sharding-compose.yml -f docker-compose.monitoring.yml up --force-recreate -d --build
	@echo "Sharded services + monitoring rebuilt with user UID=$$(id -u):$$(id -g)"

docker-run-sh-ha-clean-keep-tb:
	@echo "Rebuilding services with clean state but preserving BFT config, with sharding and HA enabled as current user..."
	@docker compose -f sharding-ha-compose.yml down
	@rm -rf ./data/mongodb_shard1_data_1 ./data/mongodb_shard1_data_2 ./data/mongodb_shard1_data_3 ./data/mongodb_shard2_data_1 ./data/mongodb_shard2_data_2 ./data/mongodb_shard2_data_3 ./data/mongodb_root_data_1 ./data/mongodb_root_data_2 ./data/mongodb_root_data_3 ./data/redis_data
	@mkdir -p ./data/genesis/root ./data/genesis-root ./data/mongodb_shard1_data_1 ./data/mongodb_shard1_data_2 ./data/mongodb_shard1_data_3 ./data/mongodb_shard2_data_1 ./data/mongodb_shard2_data_2 ./data/mongodb_shard2_data_3 ./data/mongodb_root_data_1 ./data/mongodb_root_data_2 ./data/mongodb_root_data_3 ./data/redis_data && chmod -R 777 ./data
	@mkdir -p ./logs/shard1-1 ./logs/shard1-2 ./logs/shard2-1 ./logs/shard2-2 ./logs/root-1 && chmod -R 777 ./logs
	@USER_UID=$$(id -u) USER_GID=$$(id -g) LOG_LEVEL=debug docker compose -f sharding-ha-compose.yml up --force-recreate -d --build
	@echo "Services rebuilt with user UID=$$(id -u):$$(id -g)"

docker-run-sh-ha-monitoring-clean-keep-tb:
	@echo "Rebuilding sharding+HA services with monitoring enabled as current user..."
	@docker compose -f sharding-ha-compose.yml -f docker-compose.monitoring.yml down
	@rm -rf ./data/mongodb_shard1_data_1 ./data/mongodb_shard1_data_2 ./data/mongodb_shard1_data_3 ./data/mongodb_shard2_data_1 ./data/mongodb_shard2_data_2 ./data/mongodb_shard2_data_3 ./data/mongodb_root_data_1 ./data/mongodb_root_data_2 ./data/mongodb_root_data_3 ./data/redis_data
	@mkdir -p ./data/genesis/root ./data/genesis-root ./data/mongodb_shard1_data_1 ./data/mongodb_shard1_data_2 ./data/mongodb_shard1_data_3 ./data/mongodb_shard2_data_1 ./data/mongodb_shard2_data_2 ./data/mongodb_shard2_data_3 ./data/mongodb_root_data_1 ./data/mongodb_root_data_2 ./data/mongodb_root_data_3 ./data/redis_data && chmod -R 777 ./data
	@mkdir -p ./logs/shard1-1 ./logs/shard1-2 ./logs/shard2-1 ./logs/shard2-2 ./logs/root-1 && chmod -R 777 ./logs
	@USER_UID=$$(id -u) USER_GID=$$(id -g) LOG_LEVEL=debug PROMETHEUS_TARGETS_FILE=sharded-ha.json docker compose -f sharding-ha-compose.yml -f docker-compose.monitoring.yml up --force-recreate -d --build
	@echo "Sharding+HA services + monitoring rebuilt with user UID=$$(id -u):$$(id -g)"

docker-run-bft-sh-clean:
	@echo "Rebuilding fixed 2-shard BFT services with clean state as current user..."
	@docker compose -f bft-sharding-compose.yml down --remove-orphans
	@rm -rf ./data/bft-sharding ./logs/bft-shard0 ./logs/bft-shard1
	@mkdir -p ./data/bft-sharding/genesis ./data/bft-sharding/genesis-root ./data/bft-sharding/mongodb_shard0_data ./data/bft-sharding/mongodb_shard1_data ./data/bft-sharding/redis_data ./data/bft-sharding/smt-rocksdb-shard0 ./data/bft-sharding/smt-rocksdb-shard1
	@rm -rf ./data/bft-sharding/genesis/root
	@chmod -R 777 ./data/bft-sharding
	@mkdir -p ./logs/bft-shard0 ./logs/bft-shard1 && chmod -R 777 ./logs/bft-shard0 ./logs/bft-shard1
	@docker network inspect aggregator-go_default >/dev/null 2>&1 || docker network create aggregator-go_default >/dev/null
	@USER_UID=$$(id -u) USER_GID=$$(id -g) LOG_LEVEL=$${LOG_LEVEL:-info} docker compose -f bft-sharding-compose.yml up --force-recreate -d --build
	@echo "Fixed 2-shard BFT services rebuilt with user UID=$$(id -u):$$(id -g)"

docker-run-bft-sh-ha-clean:
	@echo "Rebuilding fixed 2-shard BFT HA services with clean state as current user..."
	@docker compose -f bft-sharding-ha-compose.yml down --remove-orphans
	@rm -rf ./data/bft-sharding ./logs/bft-shard0 ./logs/bft-shard1 ./logs/bft-shard0-b ./logs/bft-shard1-b
	@mkdir -p ./data/bft-sharding/genesis ./data/bft-sharding/genesis-root ./data/bft-sharding/mongodb_shard0_data ./data/bft-sharding/mongodb_shard1_data ./data/bft-sharding/redis_data ./data/bft-sharding/smt-rocksdb-shard0 ./data/bft-sharding/smt-rocksdb-shard1 ./data/bft-sharding/smt-rocksdb-shard0-b ./data/bft-sharding/smt-rocksdb-shard1-b
	@rm -rf ./data/bft-sharding/genesis/root
	@chmod -R 777 ./data/bft-sharding
	@mkdir -p ./logs/bft-shard0 ./logs/bft-shard1 ./logs/bft-shard0-b ./logs/bft-shard1-b && chmod -R 777 ./logs/bft-shard0 ./logs/bft-shard1 ./logs/bft-shard0-b ./logs/bft-shard1-b
	@docker network inspect aggregator-go_default >/dev/null 2>&1 || docker network create aggregator-go_default >/dev/null
	@USER_UID=$$(id -u) USER_GID=$$(id -g) LOG_LEVEL=$${LOG_LEVEL:-info} docker compose -f bft-sharding-ha-compose.yml up --force-recreate -d --build
	@echo "Fixed 2-shard BFT HA services rebuilt with user UID=$$(id -u):$$(id -g)"

docker-run-bft-sh-clean-keep-tb:
	@echo "Rebuilding fixed 2-shard BFT services with clean DB/Redis state but preserving BFT genesis as current user..."
	@docker compose -f bft-sharding-compose.yml down --remove-orphans
	@rm -rf ./data/bft-sharding/mongodb_data ./data/bft-sharding/mongodb_shard0_data ./data/bft-sharding/mongodb_shard1_data ./data/bft-sharding/redis_data ./data/bft-sharding/smt-rocksdb-shard0 ./data/bft-sharding/smt-rocksdb-shard1
	@mkdir -p ./data/bft-sharding/genesis ./data/bft-sharding/genesis-root ./data/bft-sharding/mongodb_shard0_data ./data/bft-sharding/mongodb_shard1_data ./data/bft-sharding/redis_data ./data/bft-sharding/smt-rocksdb-shard0 ./data/bft-sharding/smt-rocksdb-shard1
	@rm -rf ./data/bft-sharding/genesis/root
	@chmod -R 777 ./data/bft-sharding
	@mkdir -p ./logs/bft-shard0 ./logs/bft-shard1 && chmod -R 777 ./logs/bft-shard0 ./logs/bft-shard1
	@docker network inspect aggregator-go_default >/dev/null 2>&1 || docker network create aggregator-go_default >/dev/null
	@USER_UID=$$(id -u) USER_GID=$$(id -g) LOG_LEVEL=$${LOG_LEVEL:-info} docker compose -f bft-sharding-compose.yml up --force-recreate -d --build
	@echo "Fixed 2-shard BFT services rebuilt with user UID=$$(id -u):$$(id -g)"

docker-run-bft-sh-ha-clean-keep-tb:
	@echo "Rebuilding fixed 2-shard BFT HA services with clean DB/Redis state but preserving BFT genesis as current user..."
	@docker compose -f bft-sharding-ha-compose.yml down --remove-orphans
	@rm -rf ./data/bft-sharding/mongodb_data ./data/bft-sharding/mongodb_shard0_data ./data/bft-sharding/mongodb_shard1_data ./data/bft-sharding/redis_data ./data/bft-sharding/smt-rocksdb-shard0 ./data/bft-sharding/smt-rocksdb-shard1 ./data/bft-sharding/smt-rocksdb-shard0-b ./data/bft-sharding/smt-rocksdb-shard1-b
	@mkdir -p ./data/bft-sharding/genesis ./data/bft-sharding/genesis-root ./data/bft-sharding/mongodb_shard0_data ./data/bft-sharding/mongodb_shard1_data ./data/bft-sharding/redis_data ./data/bft-sharding/smt-rocksdb-shard0 ./data/bft-sharding/smt-rocksdb-shard1 ./data/bft-sharding/smt-rocksdb-shard0-b ./data/bft-sharding/smt-rocksdb-shard1-b
	@rm -rf ./data/bft-sharding/genesis/root
	@chmod -R 777 ./data/bft-sharding
	@mkdir -p ./logs/bft-shard0 ./logs/bft-shard1 ./logs/bft-shard0-b ./logs/bft-shard1-b && chmod -R 777 ./logs/bft-shard0 ./logs/bft-shard1 ./logs/bft-shard0-b ./logs/bft-shard1-b
	@docker network inspect aggregator-go_default >/dev/null 2>&1 || docker network create aggregator-go_default >/dev/null
	@USER_UID=$$(id -u) USER_GID=$$(id -g) LOG_LEVEL=$${LOG_LEVEL:-info} docker compose -f bft-sharding-ha-compose.yml up --force-recreate -d --build
	@echo "Fixed 2-shard BFT HA services rebuilt with user UID=$$(id -u):$$(id -g)"

docker-restart-sh-ha:
	@echo "Rebuilding and restarting sharding+HA aggregator services..."
	@docker compose -f sharding-ha-compose.yml stop aggregator-shard1-1 aggregator-shard1-2 aggregator-shard2-1 aggregator-shard2-2 aggregator-root-1
	@docker compose -f sharding-ha-compose.yml build aggregator-shard1-1 aggregator-shard1-2 aggregator-shard2-1 aggregator-shard2-2 aggregator-root-1
	@USER_UID=$$(id -u) USER_GID=$$(id -g) LOG_LEVEL=debug docker compose -f sharding-ha-compose.yml up -d --force-recreate --no-deps aggregator-shard1-1 aggregator-shard1-2 aggregator-shard2-1 aggregator-shard2-2 aggregator-root-1
	@echo "Sharding+HA Aggregator services restarted"

docker-restart-bft-sh:
	@echo "Rebuilding and restarting fixed 2-shard BFT aggregator services..."
	@docker compose -f bft-sharding-compose.yml stop aggregator-bft-shard0 aggregator-bft-shard1
	@docker compose -f bft-sharding-compose.yml build aggregator-bft-shard0 aggregator-bft-shard1
	@LOG_LEVEL=debug docker compose -f bft-sharding-compose.yml up -d --force-recreate --no-deps aggregator-bft-shard0 aggregator-bft-shard1
	@echo "Fixed 2-shard BFT aggregator services restarted"
