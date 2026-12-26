COMPOSE := docker compose -f infra/docker-compose.yml

.PHONY: help up down reset-db ps logs vet test test-integration build chaos flink-build spark-calibrate clean

help: ## Show available targets
	@grep -E '^[a-zA-Z0-9_-]+:.*?## .*$$' $(MAKEFILE_LIST) | \
		awk 'BEGIN {FS = ":.*?## "}; {printf "  %-16s %s\n", $$1, $$2}'

up: ## Start core local infrastructure (Postgres, Kafka KRaft)
	$(COMPOSE) --profile core up -d

down: ## Stop all Compose services
	$(COMPOSE) --profile core --profile analytics --profile streaming down

reset-db: ## Stop infrastructure and wipe local volumes to re-run migrations
	$(COMPOSE) --profile core --profile analytics --profile streaming down -v

ps: ## Show status of containers
	$(COMPOSE) --profile core --profile analytics --profile streaming ps

logs: ## Follow logs from core containers
	$(COMPOSE) --profile core logs -f

vet: ## Run go vet across all packages
	go vet ./...

test: ## Run unit tests and embedded 3-node Raft test with race detector
	go test -race ./...

test-integration: ## Run Postgres integration tests (requires core stack running)
	go test -tags=integration -race -v ./internal/commitgate

build: ## Build all Go binaries
	go build ./...

chaos: ## Run end-to-end load, fault injection, and oracle verification
	bash scripts/chaos_smoke.sh

flink-build: ## Package the Apache Flink DataStream job JAR
	mvn -f flink/pom.xml -DskipTests package

spark-calibrate: ## Run the offline PySpark calibration & replay batch job
	$(COMPOSE) --profile batch run --rm spark-calibrate

clean: ## Remove build artifacts and temporary outputs
	rm -rf bin dist coverage.out flink/target
