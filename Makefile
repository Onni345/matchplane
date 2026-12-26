COMPOSE := docker compose -f infra/docker-compose.yml

.PHONY: help up down reset-db ps logs vet test clean

help: ## Show available targets
	@grep -E '^[a-zA-Z0-9_-]+:.*?## .*$$' $(MAKEFILE_LIST) | \
		awk 'BEGIN {FS = ":.*?## "}; {printf "  %-16s %s\n", $$1, $$2}'

up: ## Start core local infrastructure (Postgres, Kafka KRaft)
	$(COMPOSE) --profile core up -d

down: ## Stop core local infrastructure
	$(COMPOSE) --profile core down

reset-db: ## Stop infrastructure and wipe local volumes to re-run migrations
	$(COMPOSE) --profile core down -v

ps: ## Show status of core containers
	$(COMPOSE) --profile core ps

logs: ## Follow logs from core containers
	$(COMPOSE) --profile core logs -f

vet: ## Run go vet across all packages
	go vet ./...

test: ## Run unit tests with race detector
	go test -race ./...

clean: ## Remove build artifacts and temporary outputs
	rm -rf bin dist coverage.out
