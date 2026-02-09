SHELL := /bin/sh

GO ?= go
BINARY ?= proxysql-agent
CMD ?= ./cmd/proxysql-agent
OUT_DIR ?= bin
OUT ?= $(OUT_DIR)/$(BINARY)

CONFIG ?= configs/example-agent.yaml
MODE ?= agent

COMPOSE_FILE ?= test/integration/docker-compose.yml
SQLC_SCRIPT ?= scripts/generate-sqlc.sh
INTEGRATION_TEST_DSN ?=
COMPOSE_BIN ?= $(shell if docker compose version >/dev/null 2>&1; then printf '%s' "docker compose"; elif command -v docker-compose >/dev/null 2>&1; then printf '%s' "docker-compose"; fi)

.DEFAULT_GOAL := help

.PHONY: help
help: ## Show available targets.
	@awk 'BEGIN {FS = ":.*##"; printf "\nTargets:\n"} /^[a-zA-Z0-9_.-]+:.*##/ {printf "  %-26s %s\n", $$1, $$2}' $(MAKEFILE_LIST)

.PHONY: build
build: ## Build the proxysql-agent binary.
	@mkdir -p $(OUT_DIR)
	$(GO) build -o $(OUT) $(CMD)

.PHONY: run-agent
run-agent: ## Run agent mode using CONFIG.
	$(GO) run $(CMD) agent --config $(CONFIG)

.PHONY: run-stats
run-stats: ## Run stats mode using CONFIG.
	$(GO) run $(CMD) stats --config $(CONFIG)

.PHONY: validate-config
validate-config: ## Validate CONFIG for MODE (agent|stats).
	$(GO) run $(CMD) validate-config --mode $(MODE) --config $(CONFIG)

.PHONY: dry-run
dry-run: ## Dry-run CONFIG for MODE (agent|stats).
	$(GO) run $(CMD) dry-run --mode $(MODE) --config $(CONFIG)

.PHONY: test
test: ## Run all unit tests.
	$(GO) test ./...

.PHONY: test-integration
test-integration: ## Run integration-tagged Go tests (set INTEGRATION_TEST_DSN).
	PROXYSQL_AGENT_TEST_ADMIN_DSN="$(INTEGRATION_TEST_DSN)" $(GO) test -tags=integration ./...

.PHONY: fmt
fmt: ## Format all Go files.
	$(GO) fmt ./...

.PHONY: tidy
tidy: ## Tidy Go modules.
	$(GO) mod tidy

.PHONY: sqlc-generate
sqlc-generate: ## Generate sqlc code via project script.
	./$(SQLC_SCRIPT)

.PHONY: integration-up
integration-up: ## Start Docker integration environment.
	@if [ -z "$(COMPOSE_BIN)" ]; then echo "docker compose CLI not found (tried 'docker compose' and 'docker-compose')"; exit 1; fi
	@$(COMPOSE_BIN) -f $(COMPOSE_FILE) up -d

.PHONY: integration-down
integration-down: ## Stop Docker integration environment and remove volumes.
	@if [ -z "$(COMPOSE_BIN)" ]; then echo "docker compose CLI not found (tried 'docker compose' and 'docker-compose')"; exit 1; fi
	@$(COMPOSE_BIN) -f $(COMPOSE_FILE) down -v

.PHONY: integration-scenarios
integration-scenarios: ## Run assertion-based integration scenario suite.
	./scripts/integration/run-scenarios.sh

.PHONY: integration-verify
integration-verify: integration-scenarios ## Alias for full integration verification.

.PHONY: clean
clean: ## Remove local build artifacts.
	rm -rf $(OUT_DIR)
